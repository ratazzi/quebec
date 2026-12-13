"""Regression test: a crashed fork's claimed jobs must still be failed even
when the supervisor's own ``processes`` row has already been pruned.

This mirrors Solid Queue commit 9f12681. In Solid Queue the supervisor looked
up the terminated fork via ``process.supervisees.find_by(name:)``; if the
supervisor's own row had been pruned (e.g. a peer worker's maintenance loop
reaped it after a missed heartbeat from a sleep/wake), ``supervisees`` returned
nothing and the dead fork's claimed executions were never failed. The fix made
the lookup global (``SolidQueue::Process.find_by(name:)``).

Quebec's fail path is already global: ``supervisor_fail_claimed_by_pid`` looks
up the *child's* row by (pid, hostname) and fails claims scoped to that child's
process_id, never consulting the supervisor's row or ``supervisor_id``. This
test pins that invariant so a future refactor cannot reintroduce the scoping.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

from .helpers import insert_returning_id


def _insert_process(session, prefix: str, *, kind: str, pid: int, hostname: str) -> int:
    """Insert a processes row with an explicit pid/hostname; return its id."""
    row_id = insert_returning_id(
        session,
        f"INSERT INTO {prefix}_processes "
        f"(kind, last_heartbeat_at, pid, hostname, metadata, created_at, name) "
        f"VALUES (:kind, CURRENT_TIMESTAMP, :pid, :hostname, NULL, "
        f"CURRENT_TIMESTAMP, :name)",
        {"kind": kind, "pid": pid, "hostname": hostname, "name": f"{kind}-{pid}"},
    )
    session.commit()
    return row_id


def _insert_claimed(session, prefix: str, process_id: int) -> int:
    """Insert a minimal job + claimed_execution for a process_id; return job_id."""
    job_id = insert_returning_id(
        session,
        f"INSERT INTO {prefix}_jobs "
        f"(queue_name, class_name, arguments, priority, active_job_id, "
        f"scheduled_at, finished_at, concurrency_key, created_at, updated_at) "
        f"VALUES ('default', 'TestJob', '[]', 0, 'ajid', NULL, NULL, NULL, "
        f"CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    session.execute(
        text(
            f"INSERT INTO {prefix}_claimed_executions "
            f"(job_id, process_id, created_at) "
            f"VALUES (:job_id, :process_id, CURRENT_TIMESTAMP)"
        ),
        {"job_id": job_id, "process_id": process_id},
    )
    session.commit()
    return job_id


class TestSupervisorPrunedRace:
    def test_fork_claims_fail_even_after_supervisor_row_pruned(
        self, qc_with_sqlalchemy
    ):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]
        hostname = "test-host"

        # A supervisor row and a forked-worker row on the same host. The fork
        # owns a claimed execution.
        supervisor_id = _insert_process(
            session, prefix, kind="Supervisor", pid=11111, hostname=hostname
        )
        fork_pid = 22222
        fork_id = _insert_process(
            session, prefix, kind="Worker", pid=fork_pid, hostname=hostname
        )
        job_id = _insert_claimed(session, prefix, fork_id)

        # Simulate the race: a peer's maintenance loop already pruned the
        # supervisor's own processes row (missed heartbeat after sleep/wake).
        session.execute(
            text(f"DELETE FROM {prefix}_processes WHERE id = :id"),
            {"id": supervisor_id},
        )
        session.commit()
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": supervisor_id},
            ).scalar()
            == 0
        ), "supervisor row should be gone before the fork is reaped"

        # The supervisor notices the fork died and reaps it by (pid, hostname).
        # This is the path the bug would have broken if it were scoped to the
        # supervisor's (now-deleted) row. It must still fail the fork's claim.
        failed = qc.supervisor_fail_claimed_by_pid(fork_pid, hostname)
        assert failed == 1, (
            "dead fork's claimed execution must still be failed even though the "
            "supervisor's own processes row was pruned — the lookup is global by "
            "(pid, hostname), not scoped to supervisor_id"
        )

        session.expire_all()
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_claimed_executions WHERE job_id = :id"
                ),
                {"id": job_id},
            ).scalar()
            == 0
        ), "claim row should be removed"
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_failed_executions WHERE job_id = :id"
                ),
                {"id": job_id},
            ).scalar()
            == 1
        ), "a failed execution should be recorded so the job can be retried"
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": fork_id},
            ).scalar()
            == 0
        ), "the dead fork's process row should be pruned"

    def test_orphaned_claims_swept_when_process_row_already_gone(
        self, qc_with_sqlalchemy
    ):
        """Maintenance safety net: a claim whose process row no longer exists is
        failed regardless of which supervisor (if any) owns the sweep."""
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        # A fork row + claim, then delete the fork row directly so the claim is
        # orphaned (no backing process). No supervisor row exists at all.
        fork_id = _insert_process(
            session, prefix, kind="Worker", pid=33333, hostname="test-host"
        )
        job_id = _insert_claimed(session, prefix, fork_id)
        session.execute(
            text(f"DELETE FROM {prefix}_processes WHERE id = :id"),
            {"id": fork_id},
        )
        session.commit()

        # run_maintenance with no excluded id: the orphan sweep is global.
        pruned, orphaned = qc.supervisor_run_maintenance(None)
        assert orphaned == 1, "orphaned claim must be failed by the global sweep"

        session.expire_all()
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_failed_executions WHERE job_id = :id"
                ),
                {"id": job_id},
            ).scalar()
            == 1
        )

    def test_maintenance_skips_worker_whose_heartbeat_recovers_mid_sweep(
        self, qc_with_sqlalchemy
    ):
        """Regression test: if Worker A and Worker B are both queried as stale
        by ``supervisor_run_maintenance`` and Worker B refreshes its heartbeat
        while Worker A is being pruned, Worker B must NOT be pruned and its
        claimed execution must NOT be marked failed."""
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]
        db_url = qc_with_sqlalchemy["db_url"]
        if not db_url.startswith("sqlite"):
            pytest.skip(
                "SQLite trigger used to deterministically interleave heartbeat recovery"
            )

        proc_a = _insert_process(
            session, prefix, kind="Worker", pid=44441, hostname="test-host"
        )
        proc_b = _insert_process(
            session, prefix, kind="Worker", pid=44442, hostname="test-host"
        )
        session.execute(
            text(
                f"UPDATE {prefix}_processes "
                f"SET last_heartbeat_at = '2000-01-01 00:00:00.000000' "
                f"WHERE id IN (:a, :b)"
            ),
            {"a": proc_a, "b": proc_b},
        )
        session.commit()

        job_a = _insert_claimed(session, prefix, proc_a)
        job_b = _insert_claimed(session, prefix, proc_b)

        # Fire right as Worker A is pruned so Worker B's heartbeat recovers
        # after `find_prunable` already selected both rows.
        session.execute(
            text(
                f"CREATE TRIGGER recover_b_heartbeat_{prefix} "
                f"AFTER DELETE ON {prefix}_processes "
                f"WHEN OLD.id = {proc_a} "
                f"BEGIN "
                f"  UPDATE {prefix}_processes "
                f"  SET last_heartbeat_at = CURRENT_TIMESTAMP "
                f"  WHERE id = {proc_b}; "
                f"END;"
            )
        )
        session.commit()

        pruned, orphaned = qc.supervisor_run_maintenance(None)
        assert (pruned, orphaned) == (1, 0), (
            "only Worker A should be pruned; Worker B recovered its heartbeat mid-sweep"
        )

        session.expire_all()
        # Worker A: pruned and its job moved to failed_executions.
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": proc_a},
            ).scalar()
            == 0
        )
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_claimed_executions WHERE job_id = :id"
                ),
                {"id": job_a},
            ).scalar()
            == 0
        )
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_failed_executions WHERE job_id = :id"
                ),
                {"id": job_a},
            ).scalar()
            == 1
        )

        # Worker B: still alive and still owns its claimed execution.
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": proc_b},
            ).scalar()
            == 1
        )
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_claimed_executions WHERE job_id = :id"
                ),
                {"id": job_b},
            ).scalar()
            == 1
        )
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_failed_executions WHERE job_id = :id"
                ),
                {"id": job_b},
            ).scalar()
            == 0
        )

    def test_maintenance_keeps_process_row_when_claim_lookup_fails(
        self, qc_with_sqlalchemy
    ):
        """Regression test: the stale-process delete and the claim lookup run in
        one short transaction, so a transient error while listing claimed
        executions must roll back the delete and leave the process row for the
        next maintenance tick instead of stranding its claims."""
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]
        db_url = qc_with_sqlalchemy["db_url"]
        if not db_url.startswith("sqlite"):
            pytest.skip("renames a table to simulate a transient lookup error")

        proc_id = _insert_process(
            session, prefix, kind="Worker", pid=45551, hostname="test-host"
        )
        session.execute(
            text(
                f"UPDATE {prefix}_processes "
                f"SET last_heartbeat_at = '2000-01-01 00:00:00.000000' "
                f"WHERE id = :id"
            ),
            {"id": proc_id},
        )
        session.commit()
        job_id = _insert_claimed(session, prefix, proc_id)

        claimed = f"{prefix}_claimed_executions"
        session.execute(text(f"ALTER TABLE {claimed} RENAME TO {claimed}_bak"))
        session.commit()

        # The orphan sweep at the end of maintenance also needs the table, so
        # the call itself errors; what matters is the prune was rolled back.
        with pytest.raises(RuntimeError):
            qc.supervisor_run_maintenance(None)

        session.expire_all()
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": proc_id},
            ).scalar()
            == 1
        ), "stale process row must remain after a transient claim-lookup error"

        session.execute(text(f"ALTER TABLE {claimed}_bak RENAME TO {claimed}"))
        session.commit()

        pruned, orphaned = qc.supervisor_run_maintenance(None)
        assert (pruned, orphaned) == (1, 0)

        session.expire_all()
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": proc_id},
            ).scalar()
            == 0
        )
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {claimed} WHERE job_id = :id"),
                {"id": job_id},
            ).scalar()
            == 0
        )
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_failed_executions WHERE job_id = :id"
                ),
                {"id": job_id},
            ).scalar()
            == 1
        )
