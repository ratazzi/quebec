"""A worker claims no more jobs than it has threads.

Like Solid Queue's `pool.available_capacity`, the cap is counted in memory
(the claim ledger), not by querying claimed_executions on every poll. Jobs
that are claimed but still waiting for a free thread count against it, so a
busy worker leaves the rest of the queue in ready for other workers.
"""

from __future__ import annotations

import os
import signal
import time

import pytest
import quebec
from sqlalchemy import text

from .helpers import create_database_engine, observe_sqlite, wait_until

THREADS = 2
JOBS = 6
SHUTDOWN_GRACE = 30.0

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork()"),
    pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning"),
]


class BlockingJob(quebec.BaseClass):
    def perform(self, marker_dir: str, release: str, i: int) -> None:
        open(os.path.join(marker_dir, f"started-{i}"), "w").close()
        deadline = time.monotonic() + 20
        while not os.path.exists(release) and time.monotonic() < deadline:
            time.sleep(0.02)


def _counts(conn, prefix: str) -> tuple[int, int]:
    def read():
        claimed = conn.execute(
            text(f"SELECT COUNT(*) FROM {prefix}_claimed_executions")
        ).scalar()
        ready = conn.execute(
            text(f"SELECT COUNT(*) FROM {prefix}_ready_executions")
        ).scalar()
        return claimed, ready

    return observe_sqlite(read)


def test_worker_claims_at_most_its_thread_count(db_url, test_prefix, tmp_path) -> None:
    release = str(tmp_path / "release")
    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        worker_threads=THREADS,
        worker_polling_interval=0.05,
    )
    assert qc.create_tables()
    qc.register_job(BlockingJob)
    for i in range(JOBS):
        BlockingJob.perform_later(qc, str(tmp_path), release, i)

    child = os.fork()
    if child == 0:
        try:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            qc.reset_after_fork()
            qc.run(spawn=["worker"], create_tables=False)
            os._exit(0)
        except BaseException:  # noqa: BLE001 - must not unwind into pytest
            os._exit(1)

    def started() -> int:
        return sum(1 for p in tmp_path.iterdir() if p.name.startswith("started-"))

    engine = create_database_engine(db_url, readonly=True)
    sql = engine.connect()
    try:
        wait_until(
            lambda: started() == THREADS,
            timeout=20,
            interval=0.02,
            message="the worker never filled its threads",
        )
        # Many polls go by while every thread is busy; none may claim more.
        for _ in range(20):
            claimed, ready = _counts(sql, test_prefix)
            assert claimed == THREADS, f"claimed {claimed} jobs with {THREADS} threads"
            assert ready == JOBS - THREADS
            time.sleep(0.05)
        assert started() == THREADS

        # Finishing jobs gives the capacity back.
        open(release, "w").close()
        wait_until(
            lambda: started() == JOBS and _counts(sql, test_prefix) == (0, 0),
            timeout=20,
            interval=0.05,
            message="the worker did not claim the rest once threads freed up",
        )
    finally:
        sql.close()
        engine.dispose()
        open(release, "w").close()
        os.kill(child, signal.SIGTERM)
        deadline = time.monotonic() + SHUTDOWN_GRACE
        while time.monotonic() < deadline:
            waited, _status = os.waitpid(child, os.WNOHANG)
            if waited == child:
                break
            time.sleep(0.05)
        else:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)
        qc.close()


class QuickJob(quebec.BaseClass):
    def perform(self, marker_dir: str, i: int) -> None:
        open(os.path.join(marker_dir, f"ran-{i}"), "w").close()


def test_a_discarded_manual_claim_does_not_hold_a_thread(
    db_url, test_prefix, tmp_path
) -> None:
    """`drain_one` before the worker starts claims a row with no process. The
    worker's startup sweep fails that orphan; its in-memory claim must go with
    it, or a one-thread worker counts itself full and never claims again."""
    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        worker_threads=1,
        worker_polling_interval=0.05,
    )
    assert qc.create_tables()
    qc.register_job(QuickJob)
    for i in range(3):
        QuickJob.perform_later(qc, str(tmp_path), i)

    child = os.fork()
    if child == 0:
        try:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            qc.reset_after_fork()
            discarded = qc.drain_one()
            del discarded
            qc.run(spawn=["worker"], create_tables=False)
            os._exit(0)
        except BaseException:  # noqa: BLE001 - must not unwind into pytest
            os._exit(1)

    try:
        wait_until(
            lambda: sum(1 for p in tmp_path.iterdir() if p.name.startswith("ran-")) == 2,
            timeout=20,
            interval=0.05,
            message="the worker never claimed past the discarded manual claim",
        )
    finally:
        os.kill(child, signal.SIGTERM)
        deadline = time.monotonic() + SHUTDOWN_GRACE
        while time.monotonic() < deadline:
            waited, _status = os.waitpid(child, os.WNOHANG)
            if waited == child:
                break
            time.sleep(0.05)
        else:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)
        qc.close()
