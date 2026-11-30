"""Batch claims taken in one statement keep the transactional claim's result.

On PostgreSQL the common poll — every queue, or one named queue, with no queue
or rate limits — claims in one statement that locks, deletes and inserts the
claims together. These check what a worker sees either way, on every backend:
global (priority, job_id) order, paused queues left alone, and a single-queue
worker taking only its queue.
"""

from __future__ import annotations

import pytest
from sqlalchemy import text

import quebec

from .helpers import create_database_engine


class ClaimJob(quebec.BaseClass):
    def perform(self, value: int) -> None:
        pass


def _quebec(db_url: str, test_prefix: str) -> quebec.Quebec:
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    assert qc.create_tables() is True
    qc.register_job(ClaimJob)
    return qc


def _count(engine, sql: str) -> int:
    with engine.connect() as connection:
        return connection.execute(text(sql)).scalar_one()


def _seed(qc) -> dict[str, tuple[int, int]]:
    """Jobs whose queue names sort opposite to their priority. Returns
    active_job_id -> (priority, job id)."""
    seeded = {}
    for i, (queue, priority) in enumerate(
        [("a", 5), ("z", -5), ("m", 0), ("a", -5), ("z", 5), ("m", 0)]
    ):
        job = ClaimJob.set(queue=queue, priority=priority).perform_later(qc, i)
        seeded[job.active_job_id] = (priority, job.id)
    return seeded


def test_all_queues_claim_in_global_priority_order(db_url, test_prefix) -> None:
    qc = _quebec(db_url, test_prefix)
    engine = create_database_engine(db_url)
    try:
        seeded = _seed(qc)
        first = qc.drain_batch(4)
        rest = qc.drain_batch(10)

        claimed = [seeded[execution.jid] for execution in first + rest]
        assert claimed == sorted(seeded.values())
        assert [seeded[e.jid] for e in first] == sorted(seeded.values())[:4]
        assert _count(engine, f"SELECT COUNT(*) FROM {test_prefix}_ready_executions") == 0
        assert _count(engine, f"SELECT COUNT(*) FROM {test_prefix}_claimed_executions") == 6
        assert qc.drain_batch(5) == []
    finally:
        qc.close()
        engine.dispose()


def test_paused_queue_is_not_claimed(db_url, test_prefix) -> None:
    qc = _quebec(db_url, test_prefix)
    engine = create_database_engine(db_url)
    try:
        _seed(qc)
        assert qc.pause_queue("m") is True

        claimed = qc.drain_batch(10)

        assert sorted(e.queue for e in claimed) == ["a", "a", "z", "z"]
        assert _count(
            engine,
            f"SELECT COUNT(*) FROM {test_prefix}_ready_executions WHERE queue_name = 'm'",
        ) == 2
    finally:
        qc.close()
        engine.dispose()


def test_single_queue_worker_claims_only_its_queue(
    db_url, test_prefix, monkeypatch, tmp_path
) -> None:
    queue_yml = tmp_path / "queue.yml"
    queue_yml.write_text("development:\n  workers:\n    - queues: z\n")
    monkeypatch.setenv("QUEBEC_CONFIG", str(queue_yml))
    monkeypatch.delenv("QUEBEC_ENV", raising=False)
    qc = _quebec(db_url, test_prefix)
    try:
        _seed(qc)
        qc.apply_worker_config(0)

        claimed = qc.drain_batch(10)
        assert [e.queue for e in claimed] == ["z", "z"]

        assert qc.pause_queue("z") is True
        ClaimJob.set(queue="z").perform_later(qc, 99)
        assert qc.drain_batch(10) == []
    finally:
        qc.close()


@pytest.mark.parametrize("batch_size", [1, 3])
def test_claims_never_exceed_the_batch_size(db_url, test_prefix, batch_size) -> None:
    qc = _quebec(db_url, test_prefix)
    try:
        _seed(qc)
        assert len(qc.drain_batch(batch_size)) == batch_size
    finally:
        qc.close()
