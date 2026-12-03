"""`graceful_shutdown()` runs once, and a second caller waits for it.

The wait loop finishes a shutdown Quebec began on its own (say, its process
row was pruned) by calling `graceful_shutdown()`. When user code already
called it from another thread, that second call must neither run the stop
handlers again nor return early: `wait()` would then return, and the program
could exit while the first call is still draining running jobs.
"""

from __future__ import annotations

import subprocess
import sys

SCRIPT = """
import sys
import threading
import time

import quebec

qc = quebec.Quebec(
    sys.argv[1],
    table_name_prefix=sys.argv[2],
    use_listen_notify=False,
    shutdown_timeout=20,
)
qc.create_tables()
started = threading.Event()


class SlowJob(quebec.BaseClass):
    def perform(self):
        started.set()
        time.sleep(2)
        print("job done", flush=True)


def slow_stop():
    print("handler ran", flush=True)


qc.register_job(SlowJob)
qc.on_stop(slow_stop)
qc.start()
SlowJob.perform_later(qc)


def shut_down():
    started.wait(10)
    qc.graceful_shutdown()


threading.Thread(target=shut_down, daemon=True).start()
qc.wait()
print("wait returned", flush=True)
"""


def test_a_second_graceful_shutdown_waits_for_the_first(db_url, test_prefix):
    result = subprocess.run(
        [sys.executable, "-c", SCRIPT, db_url, test_prefix],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("handler ran") == 1, result.stdout
    # The drain the first call began finished the running job...
    assert "job done" in result.stdout, result.stdout
    # ...and the process ended with that call's exit, not with the main
    # thread running ahead of it while the job still ran.
    assert "wait returned" not in result.stdout, result.stdout
