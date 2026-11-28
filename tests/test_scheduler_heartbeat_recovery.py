"""A transient heartbeat write failure must not stop the scheduler."""

from datetime import datetime, timedelta, timezone

import quebec
from sqlalchemy import text

from .helpers import create_database_engine, database_engine, observe_sqlite, wait_until

RECURRING = """
test:
  rare_job:
    class: RareJob
    schedule: every year
"""


def _fail_heartbeats_until(db_url, prefix, fault_until):
    """Fail every update of the processes table until `fault_until` on the
    database clock. The fault has to expire on its own: dropping the trigger
    from here while the scheduler runs would race Quebec's own writes on
    SQLite."""
    with database_engine(db_url) as engine, engine.begin() as setup:
        if setup.dialect.name == "postgresql":
            setup.execute(
                text(f"""
                CREATE FUNCTION {prefix}_fail_heartbeat() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    IF clock_timestamp() < TIMESTAMPTZ '{fault_until.isoformat()}' THEN
                        RAISE EXCEPTION 'transient heartbeat failure';
                    END IF;
                    RETURN NEW;
                END $$
            """)
            )
            setup.execute(
                text(f"""
                CREATE TRIGGER fail_heartbeat BEFORE UPDATE ON {prefix}_processes
                FOR EACH ROW EXECUTE FUNCTION {prefix}_fail_heartbeat()
            """)
            )
        elif setup.dialect.name == "mysql":
            setup.execute(
                text(f"""
                CREATE TRIGGER {prefix}_fail_heartbeat BEFORE UPDATE ON {prefix}_processes
                FOR EACH ROW
                IF UTC_TIMESTAMP(6) < '{fault_until:%Y-%m-%d %H:%M:%S.%f}' THEN
                    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'transient heartbeat failure';
                END IF
            """)
            )
        else:
            setup.execute(
                text(f"""
                CREATE TRIGGER fail_heartbeat BEFORE UPDATE ON {prefix}_processes
                WHEN julianday('now') < julianday('{fault_until:%Y-%m-%d %H:%M:%S.%f}')
                BEGIN SELECT RAISE(FAIL, 'transient heartbeat failure'); END
            """)
            )


def test_scheduler_keeps_heartbeating_after_heartbeat_error(
    db_url, test_prefix, tmp_path, monkeypatch
):
    schedule = tmp_path / "recurring.yml"
    schedule.write_text(RECURRING)
    monkeypatch.setenv("QUEBEC_RECURRING_SCHEDULE", str(schedule))
    monkeypatch.setenv("QUEBEC_ENV", "test")

    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        process_heartbeat_interval=0.05,
    )
    qc.create_tables()

    class RareJob(quebec.BaseClass):
        def perform(self):
            pass

    qc.register_job(RareJob)
    fault_until = datetime.now(timezone.utc) + timedelta(seconds=1)
    _fail_heartbeats_until(db_url, test_prefix, fault_until)

    engine = create_database_engine(db_url, readonly=True)
    sql = engine.connect()

    def heartbeat():
        return observe_sqlite(
            lambda: sql.execute(
                text(
                    f"SELECT last_heartbeat_at FROM {test_prefix}_processes "
                    "WHERE kind = 'Scheduler'"
                )
            ).scalar()
        )

    try:
        qc.spawn_scheduler()
        wait_until(lambda: heartbeat() is not None, timeout=2)
        # Let the fault heal, then the heartbeat has to move again.
        wait_until(lambda: datetime.now(timezone.utc) > fault_until, timeout=3)
        before = heartbeat()
        wait_until(
            lambda: heartbeat() != before,
            timeout=3,
            message="scheduler stopped heartbeating after a heartbeat error",
        )
    finally:
        sql.close()
        engine.dispose()
        qc.close()
