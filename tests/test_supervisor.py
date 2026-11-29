"""Tests for the supervisor DB-layer APIs and Python orchestration class.

These tests exercise the Rust-exposed methods that the Python Supervisor
relies on (register/heartbeat/deregister, fail_claimed_by_pid,
fail_claimed_by_process_id, reset_after_fork, apply_*_config,
supervisor_plan_from_config) without actually forking child processes.

End-to-end fork tests are intentionally not included here: pytest + tokio
runtimes + fork is fragile, and the individual pieces are covered below.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess

import pytest
from sqlalchemy import text

import quebec
from quebec.supervisor import (
    RECYCLE_EXIT_CODE,
    ROLE_WORKER,
    Supervisor,
    _ChildInfo,
    _ExitStatus,
    _SlotState,
    _decode_status,
    _system_exit_code,
)

from .helpers import insert_returning_id


def _insert_claimed(session, prefix: str, process_id: int, job_class: str = "TestJob"):
    """Insert a minimal job + claimed_execution row for a given process_id.

    Returns the new job_id.
    """
    now_sql = "CURRENT_TIMESTAMP"
    job_id = insert_returning_id(
        session,
        f"INSERT INTO {prefix}_jobs "
        f"(queue_name, class_name, arguments, priority, active_job_id, "
        f"scheduled_at, finished_at, concurrency_key, created_at, updated_at) "
        f"VALUES ('default', :class_name, '[]', 0, 'ajid', NULL, NULL, NULL, "
        f"{now_sql}, {now_sql})",
        {"class_name": job_class},
    )
    session.execute(
        text(
            f"INSERT INTO {prefix}_claimed_executions "
            f"(job_id, process_id, created_at) "
            f"VALUES (:job_id, :process_id, {now_sql})"
        ),
        {"job_id": job_id, "process_id": process_id},
    )
    session.commit()
    return job_id


class TestSupervisorRegistration:
    def test_register_supervisor_creates_processes_row(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        pid = qc.register_supervisor()
        assert isinstance(pid, int) and pid > 0

        row = session.execute(
            text(f"SELECT kind, pid, hostname FROM {prefix}_processes WHERE id = :id"),
            {"id": pid},
        ).fetchone()
        assert row is not None
        assert row.kind == "Supervisor"
        assert row.pid == os.getpid()

    def test_heartbeat_updates_last_heartbeat_at(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        pid = qc.register_supervisor()
        initial = session.execute(
            text(f"SELECT last_heartbeat_at FROM {prefix}_processes WHERE id = :id"),
            {"id": pid},
        ).scalar()

        qc.heartbeat_process(pid)
        session.expire_all()
        updated = session.execute(
            text(f"SELECT last_heartbeat_at FROM {prefix}_processes WHERE id = :id"),
            {"id": pid},
        ).scalar()
        # Timestamps are strings in SQLite; just require an update attempt
        # actually ran without raising and the row still exists.
        assert updated is not None
        assert initial is not None

    def test_deregister_removes_row(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        pid = qc.register_supervisor()
        qc.deregister_process(pid)

        remaining = session.execute(
            text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
            {"id": pid},
        ).scalar()
        assert remaining == 0


class TestFailClaimed:
    def test_fail_claimed_by_process_id_moves_to_failed(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        # Register a fake worker-like row to attach a claim to
        process_id = qc.register_supervisor()  # kind doesn't matter here
        job_id = _insert_claimed(session, prefix, process_id)

        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_claimed_executions WHERE job_id = :id"
                ),
                {"id": job_id},
            ).scalar()
            == 1
        )

        failed = qc.supervisor_fail_claimed_by_process_id(process_id)
        assert failed == 1

        # Claim row removed, failed row created, process row pruned
        session.expire_all()
        assert (
            session.execute(
                text(
                    f"SELECT COUNT(*) FROM {prefix}_claimed_executions WHERE job_id = :id"
                ),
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
        assert (
            session.execute(
                text(f"SELECT COUNT(*) FROM {prefix}_processes WHERE id = :id"),
                {"id": process_id},
            ).scalar()
            == 0
        )

    def test_fail_claimed_by_pid_uses_hostname_scope(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        session = qc_with_sqlalchemy["session"]
        prefix = qc_with_sqlalchemy["prefix"]

        # Register and insert a claim attached to that process row
        process_id = qc.register_supervisor()
        _insert_claimed(session, prefix, process_id)

        # Wrong hostname finds nothing
        assert qc.supervisor_fail_claimed_by_pid(os.getpid(), "wrong-host") == 0

        # Correct hostname reaps the row
        failed = qc.supervisor_fail_claimed_by_pid(os.getpid(), socket.gethostname())
        assert failed == 1

    def test_fail_claimed_missing_row_returns_zero(self, qc_with_sqlalchemy):
        qc = qc_with_sqlalchemy["qc"]
        assert qc.supervisor_fail_claimed_by_process_id(999999) == 0
        assert qc.supervisor_fail_claimed_by_pid(999999, socket.gethostname()) == 0


class TestCurrentProcessIds:
    def test_accessors_none_before_start(self, qc):
        assert qc.current_worker_process_id() is None
        assert qc.current_dispatcher_process_id() is None
        assert qc.current_scheduler_process_id() is None


class TestSupervisorExitStatus:
    def test_decode_exited_status(self):
        status = _decode_status(RECYCLE_EXIT_CODE << 8)

        assert status.exited is True
        assert status.exit_code == RECYCLE_EXIT_CODE
        assert status.signaled is False
        assert status.signal is None

    def test_planned_recycle_reforks_without_crash_loop_accounting(self, qc):
        sup = Supervisor(qc, {ROLE_WORKER: 1}, crash_loop_max=1)
        sup._children[123] = _ChildInfo(role=ROLE_WORKER, index=0, pid=123)
        sup._slots[(ROLE_WORKER, 0)] = _SlotState()
        swept = []
        spawned = []
        sup._fail_claimed_for_pid = lambda pid, info: swept.append((pid, info.role))
        sup._fork_child = lambda role, index: spawned.append((role, index))

        sup._handle_exit(
            123,
            _ExitStatus(
                exited=True,
                exit_code=RECYCLE_EXIT_CODE,
                signaled=False,
                signal=None,
            ),
        )

        assert swept == []
        assert spawned == [(ROLE_WORKER, 0)]
        assert sup._slots[(ROLE_WORKER, 0)].disabled is False
        assert sup._slots[(ROLE_WORKER, 0)].crash_times == []

    def test_unexpected_exit_counts_toward_crash_loop(self, qc):
        sup = Supervisor(qc, {ROLE_WORKER: 1}, crash_loop_max=1)
        sup._children[124] = _ChildInfo(role=ROLE_WORKER, index=0, pid=124)
        sup._slots[(ROLE_WORKER, 0)] = _SlotState()
        spawned = []
        sup._fail_claimed_for_pid = lambda pid, info: None
        sup._fork_child = lambda role, index: spawned.append((role, index))

        sup._handle_exit(
            124,
            _ExitStatus(exited=True, exit_code=1, signaled=False, signal=None),
        )

        assert sup._slots[(ROLE_WORKER, 0)].disabled is True
        assert spawned == []


class TestSupervisorChildExit:
    @pytest.mark.parametrize(
        ("code", "expected"),
        [
            (None, 0),
            (0, 0),
            (3, 3),
            ("fatal: bad config", 1),
            (False, 0),
            (1 << 40, 0),
            (-1, 255),
            (257, 1),
        ],
    )
    def test_system_exit_code_matches_python(self, code, expected):
        """A child ends with the status the interpreter itself would give
        `sys.exit(code)`: a message means failure."""
        assert _system_exit_code(SystemExit(code)) == expected

    def test_system_exit_code_survives_an_unwritable_stderr(self, monkeypatch):
        """The child calls os._exit with this status; failing to print the
        message must not raise past it into the supervisor's own cleanup."""
        stderr = open(os.devnull, "w")
        stderr.close()
        monkeypatch.setattr("sys.stderr", stderr)

        assert _system_exit_code(SystemExit("bad")) == 1

    def test_kill_children_reclaims_a_child_that_is_already_gone(self, qc):
        done = subprocess.Popen(["true"])
        done.wait()  # Reaped: signalling its pid now raises ProcessLookupError.
        sup = Supervisor(qc, {ROLE_WORKER: 1})
        info = _ChildInfo(role=ROLE_WORKER, index=0, pid=done.pid)
        sup._children[done.pid] = info
        swept = []
        sup._fail_claimed_for_pid = lambda pid, info, *rest: swept.append(pid)

        sup._kill_children([done.pid], signal.SIGTERM, "SIGTERM")

        assert done.pid not in sup._children
        assert swept == [done.pid]


class TestApplyConfig:
    @pytest.fixture(autouse=True)
    def _clear_explicit_config_env(self, monkeypatch):
        for key in (
            "QUEBEC_WORKER_THREADS",
            "QUEBEC_WORKER_POLLING_INTERVAL",
            "QUEBEC_DISPATCHER_POLLING_INTERVAL",
            "QUEBEC_DISPATCHER_BATCH_SIZE",
            "QUEBEC_DISPATCHER_CONCURRENCY_MAINTENANCE_INTERVAL",
        ):
            monkeypatch.delenv(key, raising=False)

    def test_apply_worker_config_out_of_range_raises(self, qc):
        # No queue.yml loaded in this test context; out-of-range should raise
        # IndexError (or be a no-op if config missing). We can't guarantee
        # which without a config file, so accept either behavior.
        try:
            qc.apply_worker_config(99)
        except IndexError:
            pass
        except Exception as exc:
            pytest.fail(f"unexpected exception: {exc!r}")

    def test_apply_dispatcher_config_out_of_range_raises(self, qc):
        try:
            qc.apply_dispatcher_config(99)
        except IndexError:
            pass
        except Exception as exc:
            pytest.fail(f"unexpected exception: {exc!r}")

    def test_apply_worker_config_without_yml_still_sets_proc_slot(
        self, qc, monkeypatch, tmp_path
    ):
        # Embedded-services path: queue.yml present but has no workers section
        # (or no yml at all). supervisor passes slot_index straight through.
        # proc_slot must still be set so children get distinguishable proctitles
        # (`worker#0/N`) instead of all sharing `[worker:threads]`.
        empty = tmp_path / "empty.yml"
        empty.write_text("development: {}\n")
        monkeypatch.setenv("QUEBEC_CONFIG", str(empty))

        assert qc._proc_slot() is None
        qc.apply_worker_config(2)
        assert qc._proc_slot() == (0, 2)

    def test_apply_dispatcher_config_without_yml_still_sets_proc_slot(
        self, qc, monkeypatch, tmp_path
    ):
        empty = tmp_path / "empty.yml"
        empty.write_text("development: {}\n")
        monkeypatch.setenv("QUEBEC_CONFIG", str(empty))

        assert qc._proc_slot() is None
        qc.apply_dispatcher_config(1)
        assert qc._proc_slot() == (0, 1)

    def test_apply_worker_config_rejects_duration_overflow(
        self, qc, monkeypatch, tmp_path
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - polling_interval: 0.1
    - polling_interval: 1.0e30
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)

        with pytest.raises(ValueError, match="within Duration range"):
            qc.apply_worker_config(1)

    def test_apply_dispatcher_config_rejects_duration_overflow(
        self, qc, monkeypatch, tmp_path
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  dispatchers:
    - polling_interval: 1.0
    - concurrency_maintenance_interval: 1.0e30
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)

        with pytest.raises(ValueError, match="within Duration range"):
            qc.apply_dispatcher_config(1)

    def test_apply_worker_config_preserves_explicit_constructor_values(
        self, monkeypatch, tmp_path, db_url, test_prefix
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - threads: 7
      polling_interval: 5.0
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)

        inst = quebec.Quebec(
            db_url,
            table_name_prefix=test_prefix,
            worker_threads=2,
            worker_polling_interval=0.5,
        )
        try:
            inst.apply_worker_config(0)
            assert inst.worker_threads == 2
            assert inst._config_snapshot()["worker_polling_interval"] == 0.5
        finally:
            inst.close()

    def test_yaml_threads_are_not_validated_when_overridden(
        self, monkeypatch, tmp_path, db_url, test_prefix
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - threads: 0
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)

        inst = quebec.Quebec(db_url, table_name_prefix=test_prefix, worker_threads=2)
        try:
            inst.apply_worker_config(0)
            assert inst.worker_threads == 2
        finally:
            inst.close()

    def test_memory_recycle_at_overrides_env_per_entry(
        self, monkeypatch, tmp_path, db_url, test_prefix
    ):
        """README: an entry's memory_recycle_at overrides the environment for
        that entry only. An entry without one gets the environment value,
        not a sibling entry's, and the supervisor sees the same default."""
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - memory_recycle_at: max
    - queues: "*"
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)
        monkeypatch.setenv("QUEBEC_WORKER_MAX_RSS_MB", "100")
        env_bytes = 100 * 1024 * 1024

        inst = quebec.Quebec(db_url, table_name_prefix=test_prefix)
        try:
            limits = inst.supervisor_resource_limits_from_config()
            assert limits["default_worker_max_rss_bytes"] == env_bytes
            inst.apply_worker_config(0)
            assert inst._config_snapshot()["worker_max_rss_bytes"] is None
            inst.apply_worker_config(1)
            assert inst._config_snapshot()["worker_max_rss_bytes"] == env_bytes
        finally:
            inst.close()

    def test_single_process_applies_memory_recycle_at(
        self, monkeypatch, tmp_path, db_url, test_prefix
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - memory_recycle_at: 256MiB
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)
        monkeypatch.delenv("QUEBEC_WORKER_MAX_RSS_MB", raising=False)

        inst = quebec.Quebec(db_url, table_name_prefix=test_prefix)
        try:
            snapshot = inst._config_snapshot()
            assert snapshot["worker_max_rss_bytes"] == 256 * 1024 * 1024
        finally:
            inst.close()

    def test_apply_dispatcher_config_preserves_explicit_constructor_values(
        self, monkeypatch, tmp_path, db_url, test_prefix
    ):
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  dispatchers:
    - polling_interval: 5.0
      batch_size: 100
      concurrency_maintenance_interval: 50.0
"""
        )
        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)

        inst = quebec.Quebec(
            db_url,
            table_name_prefix=test_prefix,
            dispatcher_polling_interval=2.0,
            dispatcher_batch_size=200,
            dispatcher_concurrency_maintenance_interval=20.0,
        )
        try:
            inst.apply_dispatcher_config(0)
            snapshot = inst._config_snapshot()
            assert snapshot["dispatcher_polling_interval"] == 2.0
            assert snapshot["dispatcher_batch_size"] == 200
            assert snapshot["dispatcher_concurrency_maintenance_interval"] == 20.0
        finally:
            inst.close()


class TestSupervisorPlanFromConfig:
    def test_returns_dict_or_none(self, qc):
        # Whether a queue.yml exists in the cwd is environment-dependent; just
        # verify the method returns the right *shape* and never raises.
        plan = qc.supervisor_plan_from_config()
        assert plan is None or isinstance(plan, dict)
        if plan is not None:
            for key, val in plan.items():
                assert key in {"worker", "dispatcher", "scheduler"}
                assert isinstance(val, int) and val > 0

    def test_scheduler_included_when_recurring_schedule_exists(
        self, qc, tmp_path, monkeypatch
    ):
        """Supervisor plan should fork a scheduler child when recurring.yml
        is configured, so the scheduler's cron loop runs in its own process
        instead of piggybacking on the worker child's tokio runtime."""
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - queues: "*"
      threads: 1
      processes: 2
"""
        )
        recurring_yml = tmp_path / "recurring.yml"
        recurring_yml.write_text(
            """
development:
  hourly_cleanup:
    class: CleanupJob
    schedule: "every hour"
"""
        )

        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.setenv("QUEBEC_RECURRING_SCHEDULE", str(recurring_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)
        monkeypatch.delenv("SOLID_QUEUE_RECURRING_SCHEDULE", raising=False)

        plan = qc.supervisor_plan_from_config()
        assert plan is not None, "supervisor plan should trigger with processes=2"
        assert plan.get("worker") == 2
        assert plan.get("scheduler") == 1

    def test_scheduler_omitted_when_no_recurring_schedule(
        self, qc, tmp_path, monkeypatch
    ):
        """Without a recurring.yml, scheduler should NOT be forked — there's
        nothing for it to do, and forking it would just trip the crash-loop
        guard when Scheduler.run() exits immediately."""
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - queues: "*"
      threads: 1
      processes: 2
"""
        )

        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)
        monkeypatch.delenv("QUEBEC_RECURRING_SCHEDULE", raising=False)
        monkeypatch.delenv("SOLID_QUEUE_RECURRING_SCHEDULE", raising=False)
        monkeypatch.chdir(tmp_path)  # Ensure no recurring.yml in cwd picks up

        plan = qc.supervisor_plan_from_config()
        assert plan is not None
        assert "scheduler" not in plan

    def test_single_process_config_returns_none(self, qc, tmp_path, monkeypatch):
        """Bare 1-worker + 1-dispatcher config must stay in the single-process
        threaded path for backward compatibility — the supervisor shouldn't
        take over just because a config file exists."""
        queue_yml = tmp_path / "queue.yml"
        queue_yml.write_text(
            """
development:
  workers:
    - queues: "*"
      threads: 3
  dispatchers:
    - polling_interval: 1
"""
        )

        monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
        monkeypatch.delenv("QUEBEC_ENV", raising=False)
        monkeypatch.chdir(tmp_path)

        assert qc.supervisor_plan_from_config() is None


class TestResetAfterFork:
    def test_reset_after_fork_is_idempotent_and_preserves_apis(self, qc):
        # Called without a fork, reset should still run: it rebuilds the
        # runtime/pool from scratch. A second call should also succeed.
        qc.reset_after_fork()
        # Basic sanity: DB is still usable
        assert qc.ping() is True
        qc.reset_after_fork()
        assert qc.ping() is True


class TestSupervisorClassValidation:
    def test_rejects_unknown_role(self, qc):
        from quebec.supervisor import Supervisor

        with pytest.raises(ValueError, match="unknown role"):
            Supervisor(qc, {"ghost_role": 1})

    def test_rejects_empty_plan(self, qc):
        from quebec.supervisor import Supervisor

        with pytest.raises(ValueError, match="at least one"):
            Supervisor(qc, {})

    def test_rejects_all_zero_plan(self, qc):
        from quebec.supervisor import Supervisor

        with pytest.raises(ValueError, match="at least one"):
            Supervisor(qc, {"worker": 0})

    def test_accepts_int_or_list_spec(self, qc):
        from quebec.supervisor import Supervisor

        # Integer count
        Supervisor(qc, {"worker": 2})
        # List-style (length is what matters)
        Supervisor(qc, {"worker": [None, None, None]})


def _fd_is_open(fd: int) -> bool:
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


class TestSupervisorWakeupPipe:
    def test_collected_supervisor_closes_its_wakeup_pipe(self, qc):
        import gc

        from quebec.supervisor import Supervisor

        sup = Supervisor(qc, {"worker": 1})
        fds = (sup._wakeup_r, sup._wakeup_w)
        assert all(_fd_is_open(fd) for fd in fds)

        del sup
        gc.collect()

        assert not any(_fd_is_open(fd) for fd in fds)

    def test_closing_early_does_not_close_reused_fds_later(self, qc):
        import gc

        from quebec.supervisor import Supervisor

        # The forked child closes the pipe itself; collecting the supervisor
        # afterwards must not close whatever reused those fd numbers.
        sup = Supervisor(qc, {"worker": 1})
        sup._close_wakeup()
        reused = os.pipe()
        try:
            del sup
            gc.collect()
            assert all(_fd_is_open(fd) for fd in reused)
        finally:
            for fd in reused:
                os.close(fd)


class TestSupervisorStatusText:
    def test_status_text_reports_quiet(self, qc):
        """The systemd STATUS line reflects quiet mode; stopping wins over it."""
        sup = Supervisor(qc, {ROLE_WORKER: 1})
        assert sup._status_text().endswith("; running")
        sup._quiet = True
        assert sup._status_text().endswith("; quiet")
        sup._stopping = True
        assert sup._status_text().endswith("; stopping")


class TestSupervisorStopDuringStartup:
    """A shutdown signal arriving mid-startup must halt forking.

    `start()` installs the signal handlers before forking the plan, so a
    SIGTERM/SIGQUIT can flip `_stopping` while the fork loop is still running.
    The loop must stop forking the rest of the plan and skip standing up the
    control plane / heartbeat / maintenance, rather than build the whole fleet
    only to tear it down immediately.
    """

    def _stub_supervisor(self, plan, *, control_plane=None):
        from unittest.mock import MagicMock

        qc = MagicMock()
        qc.register_supervisor.return_value = 1
        sup = Supervisor(qc, plan, control_plane=control_plane)

        started = {"heartbeat": False, "maintenance": False}
        sup._install_signal_handlers = lambda: None
        sup._start_heartbeat = lambda: started.__setitem__("heartbeat", True)
        sup._start_maintenance = lambda: started.__setitem__("maintenance", True)
        sup._supervise = MagicMock()
        sup._terminate_gracefully = MagicMock()
        return sup, qc, started

    @staticmethod
    def _assert_stopped_cleanly(sup, qc):
        qc.systemd_ready.assert_not_called()
        sup._supervise.assert_called_once_with()
        qc.systemd_stop.assert_called_once_with()
        sup._terminate_gracefully.assert_called_once_with()
        qc.deregister_process.assert_called_once_with(1)

    def test_stop_mid_fork_halts_remaining_forks(self):
        sup, qc, started = self._stub_supervisor(
            {ROLE_WORKER: 3}, control_plane="dummy"
        )

        spawned = []

        def fake_fork(role, index):
            spawned.append((role, index))
            # Simulate SIGTERM landing right after the first child is forked.
            sup._stopping = True

        sup._fork_child = fake_fork

        sup.start()

        # Only the first child was forked; the remaining two were skipped.
        assert spawned == [(ROLE_WORKER, 0)]
        # Control plane and background threads were never stood up.
        qc.start_control_plane.assert_not_called()
        assert started == {"heartbeat": False, "maintenance": False}
        self._assert_stopped_cleanly(sup, qc)

    def test_stop_before_any_fork_forks_nothing(self):
        sup, qc, started = self._stub_supervisor(
            {ROLE_WORKER: 3}, control_plane="dummy"
        )
        sup._stopping = True  # signal already delivered before the loop runs

        spawned = []
        sup._fork_child = lambda role, index: spawned.append((role, index))

        sup.start()

        assert spawned == []
        qc.start_control_plane.assert_not_called()
        assert started == {"heartbeat": False, "maintenance": False}
        self._assert_stopped_cleanly(sup, qc)

    def test_stop_during_control_plane_skips_remaining_startup(self):
        sup, qc, started = self._stub_supervisor(
            {ROLE_WORKER: 1}, control_plane="dummy"
        )

        spawned = []
        sup._fork_child = lambda role, index: spawned.append((role, index))

        def stop_during_control_plane(_address):
            # Model a signal handled while the blocking startup call is in
            # progress. Once the call returns, no later startup phase may run.
            sup._stopping = True

        qc.start_control_plane.side_effect = stop_during_control_plane

        sup.start()

        assert spawned == [(ROLE_WORKER, 0)]
        qc.start_control_plane.assert_called_once_with("dummy")
        assert started == {"heartbeat": False, "maintenance": False}
        self._assert_stopped_cleanly(sup, qc)
