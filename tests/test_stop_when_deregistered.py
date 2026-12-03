"""A process whose registration is gone stops, as in Solid Queue.

Solid Queue's `Registrable#heartbeat` stops a process when its row is gone
(`stop_to_be_replaced`): it was pruned after a stale heartbeat, and the
pruner has already failed its claims. A supervised child is then replaced.
A standalone Quebec process used to log and carry on under the deleted id,
so every job it claimed afterwards was failed by the next orphan sweep. It
now shuts down too, exiting as on SIGTERM instead of idling.
"""

from __future__ import annotations

import subprocess
import sys
import time

import quebec
from sqlalchemy import text

from .helpers import create_database_engine, observe_sqlite, wait_until

SCRIPT = """
import sys
import quebec

qc = quebec.Quebec(
    sys.argv[1],
    table_name_prefix=sys.argv[2],
    process_heartbeat_interval=0.1,
    use_listen_notify=False,
)
qc.run()
"""


def test_standalone_process_stops_when_its_row_is_gone(db_url, test_prefix):
    engine = create_database_engine(db_url)
    processes = f"{test_prefix}_processes"

    def rows():
        def read():
            with engine.connect() as connection:
                return connection.execute(
                    text(f"SELECT id, kind FROM {processes}")
                ).fetchall()

        return observe_sqlite(read)

    setup = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    setup.create_tables()
    setup.close()

    child = subprocess.Popen(
        [sys.executable, "-c", SCRIPT, db_url, test_prefix],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        wait_until(
            lambda: {kind for _, kind in rows()} >= {"Worker", "Dispatcher"},
            timeout=10,
            message="the process never registered",
        )

        def prune():
            with engine.begin() as connection:
                connection.execute(text(f"DELETE FROM {processes}"))

        observe_sqlite(prune)

        output, _ = child.communicate(timeout=15)
        assert child.returncode == 0, output
        assert "no longer exists; initiating graceful shutdown" in output
        # It stopped instead of registering again.
        time.sleep(0.3)
        assert rows() == []
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        engine.dispose()
