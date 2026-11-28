"""Zero polling and heartbeat intervals must not panic the process loops."""

import quebec
from sqlalchemy import text

from .helpers import create_database_engine, observe_sqlite, wait_until

RECURRING = """
test:
  rare_job:
    class: ZeroIntervalJob
    schedule: every year
"""


class ZeroIntervalJob(quebec.BaseClass):
    def perform(self):
        pass


def test_zero_intervals_keep_the_loops_running(
    db_url, test_prefix, tmp_path, monkeypatch
):
    schedule = tmp_path / "recurring.yml"
    schedule.write_text(RECURRING)
    monkeypatch.setenv("QUEBEC_RECURRING_SCHEDULE", str(schedule))
    monkeypatch.setenv("QUEBEC_ENV", "test")

    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        dispatcher_polling_interval=0,
        worker_polling_interval=0,
        process_heartbeat_interval=0,
    )
    qc.create_tables()
    qc.register_job(ZeroIntervalJob)
    # Only a running dispatcher promotes it, and only a running worker
    # claims it afterwards.
    ZeroIntervalJob.set(wait=0.2).perform_later(qc)

    engine = create_database_engine(db_url, readonly=True)
    sql = engine.connect()

    def scalars(query):
        return observe_sqlite(lambda: sql.execute(text(query)).scalars().all())

    try:
        qc.spawn_dispatcher()
        qc.spawn_scheduler()
        qc.spawn_job_claim_poller()
        wait_until(
            lambda: (
                len(scalars(f"SELECT id FROM {test_prefix}_claimed_executions")) == 1
            ),
            timeout=5,
            message="the scheduled job was never promoted and claimed",
        )
        wait_until(
            lambda: (
                sorted(scalars(f"SELECT kind FROM {test_prefix}_processes"))
                == ["Dispatcher", "Scheduler", "Worker"]
            ),
            timeout=5,
            message="a process loop did not start",
        )
    finally:
        sql.close()
        engine.dispose()
        qc.close()
