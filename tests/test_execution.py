from __future__ import annotations

import pytest
import quebec
from sqlalchemy import text

from .helpers import get_job_by_active_job_id


class ExecutingJob(quebec.BaseClass):
    executions: list[tuple[str, str]] = []

    def perform(self, subject: str, **kwargs) -> None:
        type(self).executions.append((subject, kwargs["status"]))


class BooleanExecutingJob(quebec.BaseClass):
    observed: list[tuple[bool, bool, bool]] = []

    def perform(self, dry_run: bool, **kwargs) -> None:
        type(self).observed.append(
            (dry_run, kwargs["enabled"], kwargs["options"]["nested"])
        )


def test_pick_job_and_perform_finishes_job(qc_with_sqlalchemy, db_assert) -> None:
    qc = qc_with_sqlalchemy["qc"]
    session = qc_with_sqlalchemy["session"]
    prefix = qc_with_sqlalchemy["prefix"]

    ExecutingJob.executions = []
    qc.register_job(ExecutingJob)

    enqueued = ExecutingJob.perform_later(qc, "invoice-123", status="queued")
    execution = qc.drain_one()

    assert execution.jid == enqueued.active_job_id
    assert execution.queue == "default"
    assert execution.class_name == "ExecutingJob"

    execution.perform()
    session.expire_all()

    persisted_job = get_job_by_active_job_id(session, prefix, enqueued.active_job_id)

    assert ExecutingJob.executions == [("invoice-123", "queued")]
    assert persisted_job["finished_at"] is not None
    assert db_assert.count_ready_executions() == 0
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_failed_executions() == 0


def test_bool_arguments_round_trip_to_perform_as_bool(qc_with_sqlalchemy) -> None:
    qc = qc_with_sqlalchemy["qc"]

    BooleanExecutingJob.observed = []
    qc.register_job(BooleanExecutingJob)

    BooleanExecutingJob.perform_later(
        qc,
        True,
        enabled=False,
        options={"nested": True},
    )
    execution = qc.drain_one()
    execution.perform()

    dry_run, enabled, nested = BooleanExecutingJob.observed[0]
    assert dry_run is True
    assert enabled is False
    assert nested is True


def test_after_executed_retry_treats_missing_claim_as_committed(
    qc_with_sqlalchemy, db_assert
) -> None:
    """A committed cleanup whose acknowledgement was lost is not run twice.

    The first ``perform`` creates the durable database state left by a cleanup
    transaction that committed even though its caller observed a commit error:
    the job is finished and its claimed row is gone. Restoring the worker-local
    ledger entry and driving cleanup again models the caller entering its retry
    path without knowing that the first transaction committed.

    Without the lost-ack guard, every retry re-runs the transaction, fails its
    claimed-row delete, and eventually invokes emergency cleanup, which records
    an already-finished job as failed. The guard must instead treat the missing
    claimed row as proof of the earlier commit and skip all duplicate effects.
    """
    qc = qc_with_sqlalchemy["qc"]
    session = qc_with_sqlalchemy["session"]
    prefix = qc_with_sqlalchemy["prefix"]

    ExecutingJob.executions = []
    qc.register_job(ExecutingJob)

    enqueued = ExecutingJob.perform_later(qc, "lost-ack", status="queued")
    execution = qc.drain_one()
    claimed_id = session.execute(
        text(f"SELECT id FROM {prefix}_claimed_executions WHERE job_id = :job_id"),
        {"job_id": enqueued.id},
    ).scalar_one()

    execution.perform()
    session.expire_all()

    assert db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_failed_executions() == 0

    # A lost commit acknowledgement leaves the caller's in-memory state on the
    # retry path even though all transaction effects are already durable.
    qc._set_ledger_state(claimed_id, 1)
    execution.post(None, "")
    session.expire_all()

    assert db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_failed_executions() == 0
    assert qc._ledger_state(claimed_id) is None


def test_finishing_a_job_whose_claim_is_gone_leaves_it_unfinished(
    qc_with_sqlalchemy, db_assert
) -> None:
    """The claim's delete is the ownership gate when a job finishes.

    If the claim was removed first (its process pruned, say, and the claim
    released elsewhere), the finishing worker no longer owns the job: it must
    not mark it finished, nor record it as failed. On PostgreSQL the success
    path runs as one statement that deletes the claim and updates the job
    together; this checks it writes nothing when the delete finds no row.
    """
    qc = qc_with_sqlalchemy["qc"]
    session = qc_with_sqlalchemy["session"]
    prefix = qc_with_sqlalchemy["prefix"]

    ExecutingJob.executions = []
    qc.register_job(ExecutingJob)

    enqueued = ExecutingJob.perform_later(qc, "taken-away", status="queued")
    execution = qc.drain_one()
    session.execute(
        text(f"DELETE FROM {prefix}_claimed_executions WHERE job_id = :job_id"),
        {"job_id": enqueued.id},
    )
    session.commit()

    execution.perform()
    session.expire_all()

    assert ExecutingJob.executions == [("taken-away", "queued")]
    assert not db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_failed_executions() == 0


@pytest.mark.parametrize("error", [SystemExit(3), KeyboardInterrupt()])
def test_post_records_a_base_exception_as_a_failure(
    qc_with_sqlalchemy, db_assert, error
) -> None:
    """Only `post(None, ...)` means success: an interpreter-level exception
    that is not an `Exception` still failed the job."""
    qc = qc_with_sqlalchemy["qc"]
    qc.register_job(ExecutingJob)
    enqueued = ExecutingJob.perform_later(qc, "base-exception", status="queued")
    execution = qc.drain_one()

    execution.post(error, "")

    assert not db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0


def test_retry_finishes_the_claim_and_schedules_the_next_attempt(
    qc_with_sqlalchemy, db_assert
) -> None:
    """`Execution.retry` ends this attempt like the worker's own retry path:
    the claim goes away with the retry scheduled, in one step."""
    qc = qc_with_sqlalchemy["qc"]
    qc.register_job(ExecutingJob)
    enqueued = ExecutingJob.perform_later(qc, "manual-retry", status="queued")
    execution = qc.drain_one()
    strategy = quebec.RetryStrategy((ValueError,), wait=60, attempts=3)

    execution.retry(strategy, ValueError("try again"))

    assert db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_scheduled_executions() == 1
    assert db_assert.count_failed_executions() == 0


def test_retry_out_of_attempts_fails_the_job(qc_with_sqlalchemy, db_assert) -> None:
    qc = qc_with_sqlalchemy["qc"]
    qc.register_job(ExecutingJob)
    enqueued = ExecutingJob.perform_later(qc, "manual-retry", status="queued")
    execution = qc.drain_one()
    strategy = quebec.RetryStrategy((ValueError,), wait=60, attempts=1)

    execution.retry(strategy, ValueError("no attempts left"))

    assert not db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_scheduled_executions() == 0
    assert db_assert.count_failed_executions() == 1


def test_retry_with_a_failing_wait_fails_the_job(qc_with_sqlalchemy, db_assert) -> None:
    """A custom `wait` that raises fails the job, as the worker's own
    `retry_on` does, instead of leaving the claim behind."""
    qc = qc_with_sqlalchemy["qc"]
    qc.register_job(ExecutingJob)
    enqueued = ExecutingJob.perform_later(qc, "manual-retry", status="queued")
    execution = qc.drain_one()

    def wait(attempt):
        raise RuntimeError("no delay for you")

    strategy = quebec.RetryStrategy((ValueError,), wait=wait, attempts=3)

    execution.retry(strategy, ValueError("try again"))

    assert not db_assert.job_is_finished(enqueued.id)
    assert db_assert.count_claimed_executions() == 0
    assert db_assert.count_scheduled_executions() == 0
    assert db_assert.count_failed_executions() == 1
