"""Clearing finished jobs must not hold up the worker's main loop.

The worker awaited `clear_finished_jobs` inside its main loop, and that call
deletes batch after batch (sleeping 300ms between full ones) until nothing is
left. While it ran, the worker neither claimed jobs nor sent heartbeats; with
a large enough backlog its process row went stale and was pruned. The interval
also fires once at startup, so a worker with a backlog started out stalled.
"""

from __future__ import annotations

import time

import quebec
from sqlalchemy import text

from .helpers import create_database_engine, observe_sqlite, wait_until

BACKLOG = 40


class CleanupJob(quebec.BaseClass):
    def perform(self, value):
        return None


def test_worker_claims_while_clearing_a_backlog(db_url, test_prefix):
    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        preserve_finished_jobs=True,
        clear_finished_jobs_after=0,
        # One row per delete, 300ms apart: clearing the backlog takes ~12s.
        cleanup_batch_size=1,
        cleanup_interval=3600,
        worker_polling_interval=0.05,
        use_listen_notify=False,
    )
    engine = create_database_engine(db_url, readonly=True)
    sql = engine.connect()

    def count(query):
        return observe_sqlite(lambda: sql.execute(text(query)).scalar())

    try:
        qc.create_tables()
        qc.register_job(CleanupJob)
        qc.perform_all_later([CleanupJob.build(value) for value in range(BACKLOG)])
        executions = qc.drain_batch(BACKLOG)
        assert len(executions) == BACKLOG
        for execution in executions:
            execution.perform()
        jobs = f"SELECT COUNT(*) FROM {test_prefix}_jobs"
        assert count(jobs) == BACKLOG

        # The first cleanup tick fires as the loop starts.
        qc.spawn_job_claim_poller()
        wait_until(
            lambda: count(jobs) < BACKLOG, timeout=5, message="cleanup never ran"
        )

        fresh = CleanupJob.perform_later(qc, "fresh")
        # Leaving ready_executions means the worker claimed it. (Once it has
        # run, the cleanup may delete it along with the backlog.)
        wait_until(
            lambda: (
                count(
                    f"SELECT COUNT(*) FROM {test_prefix}_ready_executions "
                    f"WHERE job_id = {fresh.id}"
                )
                == 0
            ),
            timeout=3,
            message="the worker did not claim while the cleanup was running",
        )
        # ...and the cleanup was indeed still going.
        assert count(jobs) > 1

        # Closing stops the cleanup with the worker instead of leaving it
        # deleting in the background.
        qc.close()
        left = count(jobs)
        time.sleep(1)
        assert count(jobs) == left > 0
    finally:
        sql.close()
        engine.dispose()
        qc.close()
