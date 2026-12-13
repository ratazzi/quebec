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


class MetadataCaptureJob(quebec.BaseClass):
    seen: list[dict] = []

    def before_perform(self) -> None:
        type(self).seen.append(
            {
                "phase": "before_perform",
                "id": self.id,
                "active_job_id": self.active_job_id,
                "queue_name": self.queue_name,
                "priority": self.priority,
                "class_name": self.class_name,
                "executions": self.executions,
            }
        )

    def perform(self, tag: str) -> None:
        type(self).seen.append(
            {
                "phase": "perform",
                "tag": tag,
                "id": self.id,
                "active_job_id": self.active_job_id,
                "queue_name": self.queue_name,
                "priority": self.priority,
                "class_name": self.class_name,
                "executions": self.executions,
                "created_at": self.created_at,
                "updated_at": self.updated_at,
            }
        )


class ShadowedPriorityJob(quebec.BaseClass):
    queue_as = "reports"
    priority = 3
    id = None
    executions = -1
    active_job_id = ""
    seen: list[tuple] = []

    def perform(self) -> None:
        type(self).seen.append(
            (
                self.id,
                self.executions,
                self.active_job_id,
                self.queue_name,
                self.priority,
            )
        )


class DiscardMetadataJob(quebec.BaseClass):
    seen: list[dict] = []

    discard_on = [
        quebec.DiscardStrategy(
            (ValueError,),
            lambda job, exc: DiscardMetadataJob.seen.append(
                {
                    "phase": "handler",
                    "id": job.id,
                    "active_job_id": job.active_job_id,
                    "queue_name": job.queue_name,
                    "priority": job.priority,
                }
            ),
        )
    ]

    def perform(self) -> None:
        raise ValueError("discard me")

    def after_discard(self, error) -> None:
        type(self).seen.append(
            {
                "phase": "after_discard",
                "id": self.id,
                "active_job_id": self.active_job_id,
                "queue_name": self.queue_name,
                "priority": self.priority,
            }
        )


def test_perform_receives_persisted_job_metadata(qc_with_sqlalchemy) -> None:
    """`perform()` and lifecycle hooks must observe the persisted DB metadata
    (active_job_id, queue_name, priority, class_name, timestamps), not
    `ActiveJob::new()` defaults."""
    qc = qc_with_sqlalchemy["qc"]
    MetadataCaptureJob.seen = []
    qc.register_job(MetadataCaptureJob)

    enqueued = MetadataCaptureJob.set(queue="reports", priority=7).perform_later(
        qc, "alpha"
    )
    assert enqueued.active_job_id != ""

    qc.drain_one().perform()

    assert len(MetadataCaptureJob.seen) == 2
    before, perf = MetadataCaptureJob.seen
    for snapshot in (before, perf):
        assert snapshot["id"] == enqueued.id
        assert snapshot["active_job_id"] == enqueued.active_job_id
        assert snapshot["queue_name"] == "reports"
        assert snapshot["priority"] == 7
        assert snapshot["class_name"] == "MetadataCaptureJob"
        assert snapshot["executions"] == 0
    assert perf["tag"] == "alpha"
    assert perf["created_at"] is not None
    assert perf["updated_at"] is not None


def test_perform_respects_set_priority_over_class_attribute(
    qc_with_sqlalchemy,
) -> None:
    qc = qc_with_sqlalchemy["qc"]
    ShadowedPriorityJob.seen = []
    qc.register_job(ShadowedPriorityJob)

    enqueued = ShadowedPriorityJob.set(priority=9).perform_later(qc)
    qc.drain_one().perform()

    assert ShadowedPriorityJob.seen == [
        (enqueued.id, 0, enqueued.active_job_id, "reports", 9)
    ]


def test_discard_handler_and_after_discard_receive_persisted_metadata(
    qc_with_sqlalchemy,
) -> None:
    qc = qc_with_sqlalchemy["qc"]
    DiscardMetadataJob.seen = []
    qc.register_job(DiscardMetadataJob)

    enqueued = DiscardMetadataJob.set(queue="reports", priority=7).perform_later(qc)
    qc.drain_one().perform()

    assert DiscardMetadataJob.seen == [
        {
            "phase": "handler",
            "id": enqueued.id,
            "active_job_id": enqueued.active_job_id,
            "queue_name": "reports",
            "priority": 7,
        },
        {
            "phase": "after_discard",
            "id": enqueued.id,
            "active_job_id": enqueued.active_job_id,
            "queue_name": "reports",
            "priority": 7,
        },
    ]


class PropertySideEffectJob(quebec.BaseClass):
    events: list[str] = []

    @property
    def arguments(self):
        type(self).events.append("getter")
        return "custom"

    @arguments.setter
    def arguments(self, value) -> None:
        type(self).events.append("setter")

    def perform(self) -> None:
        type(self).events.append("perform")


def test_perform_does_not_invoke_user_defined_property_getter_or_setter(
    qc_with_sqlalchemy,
) -> None:
    """Hydration must inspect class attributes statically and never execute
    user-defined `@property` getters or setters when `perform()` does not
    access them."""
    qc = qc_with_sqlalchemy["qc"]
    PropertySideEffectJob.events = []
    qc.register_job(PropertySideEffectJob)

    PropertySideEffectJob.perform_later(qc)
    qc.drain_one().perform()

    assert PropertySideEffectJob.events == ["perform"]


class SlottedMetadataJob(quebec.BaseClass):
    __slots__ = ("id", "executions", "active_job_id", "queue_name")
    seen: list[tuple] = []

    def perform(self) -> None:
        type(self).seen.append(
            (
                self.id,
                self.executions,
                self.active_job_id,
                self.queue_name,
                self.priority,
            )
        )


def test_perform_populates_builtin_slots_member_descriptors(
    qc_with_sqlalchemy,
) -> None:
    """Built-in `__slots__` member descriptors on a BaseClass subclass must be
    populated rather than left unset (which would raise AttributeError)."""
    qc = qc_with_sqlalchemy["qc"]
    SlottedMetadataJob.seen = []
    qc.register_job(SlottedMetadataJob)

    enqueued = SlottedMetadataJob.set(queue="reports", priority=7).perform_later(qc)
    qc.drain_one().perform()

    assert SlottedMetadataJob.seen == [
        (enqueued.id, 0, enqueued.active_job_id, "reports", 7)
    ]


class SetattrSpyJob(quebec.BaseClass):
    __slots__ = ("queue_name",)
    priority = 3
    calls: list[str] = []
    seen: list[tuple] = []

    def __setattr__(self, name, value) -> None:
        type(self).calls.append(name)
        super().__setattr__(name, value)

    def perform(self) -> None:
        type(self).seen.append((self.queue_name, self.priority))


def test_hydration_bypasses_user_defined_setattr(qc_with_sqlalchemy) -> None:
    """Shadowed metadata fields, whether a `__slots__` entry or a plain class
    attribute, are stored without going through a user `__setattr__`."""
    qc = qc_with_sqlalchemy["qc"]
    SetattrSpyJob.calls = []
    SetattrSpyJob.seen = []
    qc.register_job(SetattrSpyJob)

    SetattrSpyJob.set(queue="reports", priority=7).perform_later(qc)
    qc.drain_one().perform()

    assert SetattrSpyJob.seen == [("reports", 7)]
    assert not {"queue_name", "priority"} & set(SetattrSpyJob.calls)


class RetriedMetadataJob(quebec.BaseClass):
    seen: list[tuple] = []

    def perform(self) -> None:
        type(self).seen.append((self.active_job_id, self.executions))


def test_retried_attempt_sees_incremented_executions(qc_with_sqlalchemy) -> None:
    """A retried attempt is hydrated from its own persisted row, so
    `executions` counts the earlier attempt."""
    qc = qc_with_sqlalchemy["qc"]
    session = qc_with_sqlalchemy["session"]
    prefix = qc_with_sqlalchemy["prefix"]
    RetriedMetadataJob.seen = []
    qc.register_job(RetriedMetadataJob)

    enqueued = RetriedMetadataJob.perform_later(qc)
    strategy = quebec.RetryStrategy((ValueError,), wait=60, attempts=3)
    qc.drain_one().retry(strategy, ValueError("try again"))

    session.execute(
        text(
            f"INSERT INTO {prefix}_ready_executions "
            f"(job_id, queue_name, priority, created_at) "
            f"SELECT job_id, queue_name, priority, created_at "
            f"FROM {prefix}_scheduled_executions"
        )
    )
    session.execute(text(f"DELETE FROM {prefix}_scheduled_executions"))
    session.commit()
    qc.drain_one().perform()

    assert RetriedMetadataJob.seen == [(enqueued.active_job_id, 1)]


class SlottedBatchIdJob(quebec.BaseClass):
    __slots__ = ("batch_id",)
    seen: list = []

    def perform(self) -> None:
        type(self).seen.append(self.batch_id)


class ShadowedBatchIdJob(quebec.BaseClass):
    batch_id = None
    seen: list = []

    def perform(self) -> None:
        type(self).seen.append(self.batch_id)


@pytest.mark.parametrize("job_class", [SlottedBatchIdJob, ShadowedBatchIdJob])
def test_shadowed_batch_id_receives_persisted_batch(
    qc_with_sqlalchemy, job_class
) -> None:
    """A subclass shadowing `batch_id` with a `__slots__` entry or a plain class
    attribute still sees the job's batch id."""
    qc = qc_with_sqlalchemy["qc"]
    job_class.seen = []
    qc.register_job(job_class)

    batch = qc.batch()
    with batch:
        job_class.perform_later(qc)
    qc.drain_one().perform()

    assert job_class.seen == [batch.id]


class BatchMemberJob(quebec.BaseClass):
    def perform(self) -> None:
        pass


class SlottedCallbackBatchIdJob(quebec.BaseClass):
    __slots__ = ("callback_batch_id",)
    seen: list = []

    def perform(self) -> None:
        type(self).seen.append(self.callback_batch_id)


class ShadowedCallbackBatchIdJob(quebec.BaseClass):
    callback_batch_id = None
    seen: list = []

    def perform(self) -> None:
        type(self).seen.append(self.callback_batch_id)


@pytest.mark.parametrize(
    "callback_class", [SlottedCallbackBatchIdJob, ShadowedCallbackBatchIdJob]
)
def test_shadowed_callback_batch_id_receives_finished_batch(
    qc_with_sqlalchemy, callback_class
) -> None:
    """A batch callback shadowing `callback_batch_id` with a `__slots__` entry or
    a plain class attribute still sees the batch that enqueued it."""
    qc = qc_with_sqlalchemy["qc"]
    callback_class.seen = []
    qc.register_job(BatchMemberJob)
    qc.register_job(callback_class)

    with qc.batch(on_success=callback_class.build()) as batch:
        BatchMemberJob.perform_later(qc)
    qc.drain_one().perform()  # the member; finishing the batch enqueues the callback
    qc.drain_one().perform()  # the callback

    assert callback_class.seen == [batch.id]
