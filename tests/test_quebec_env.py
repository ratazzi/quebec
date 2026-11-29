"""`Quebec(url, env=...)` selects the config section everywhere, not only
while the instance is being built."""

import quebec
from sqlalchemy import text

from .helpers import create_database_engine, observe_sqlite, wait_until

QUEUE_YML = """
development:
  workers:
    - queues: "*"
      processes: 1
production:
  workers:
    - queues: "*"
      processes: 3
"""

RECURRING_YML = """
development:
  dev_task:
    class: EnvTaskJob
    schedule: every year
production:
  prod_task:
    class: EnvTaskJob
    schedule: every year
"""


class EnvTaskJob(quebec.BaseClass):
    def perform(self) -> None:
        pass


def test_env_kwarg_selects_the_config_section(
    db_url, test_prefix, tmp_path, monkeypatch
) -> None:
    queue_yml = tmp_path / "queue.yml"
    queue_yml.write_text(QUEUE_YML)
    recurring_yml = tmp_path / "recurring.yml"
    recurring_yml.write_text(RECURRING_YML)
    monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
    monkeypatch.setenv("QUEBEC_RECURRING_SCHEDULE", str(recurring_yml))
    monkeypatch.delenv("QUEBEC_ENV", raising=False)
    monkeypatch.delenv("SOLID_QUEUE_RECURRING_SCHEDULE", raising=False)

    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix, env="production")
    engine = create_database_engine(db_url, readonly=True)
    sql = engine.connect()
    try:
        qc.create_tables()
        plan = qc.supervisor_plan_from_config()
        assert plan is not None and plan.get("worker") == 3

        qc.register_job(EnvTaskJob)
        qc.spawn_scheduler()

        def task_keys():
            return observe_sqlite(
                lambda: (
                    sql.execute(
                        text(f'SELECT "key" FROM {test_prefix}_recurring_tasks')
                    )
                    .scalars()
                    .all()
                )
            )

        wait_until(lambda: task_keys() != [], timeout=5)
        assert task_keys() == ["prod_task"]
    finally:
        sql.close()
        engine.dispose()
        qc.close()
