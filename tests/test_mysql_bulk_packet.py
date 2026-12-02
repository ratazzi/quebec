"""A MySQL bulk enqueue fits the server's `max_allowed_packet`.

`perform_all_later` sends each chunk of jobs as one multi-row INSERT, and
MySQL rejects a statement larger than `max_allowed_packet`. The chunks were
cut at a fixed 16 MiB of arguments, which a server configured below that
(1 MiB here) refused outright; they now follow the server's limit.
"""

from __future__ import annotations

import pytest
import quebec
from sqlalchemy import text

from .helpers import create_database_engine

PACKET = 1024 * 1024
JOBS = 80
ARGUMENT_BYTES = (
    32 * 1024
)  # 80 jobs: ~2.5 MiB, well over the packet (TEXT holds 64 KiB)


class PacketJob(quebec.BaseClass):
    def perform(self, payload):
        return None


@pytest.fixture
def small_packet(db_url):
    if not db_url.startswith("mysql://"):
        pytest.skip("max_allowed_packet is a MySQL limit")
    engine = create_database_engine(db_url)
    with engine.connect() as connection:
        original = connection.execute(
            text("SELECT @@GLOBAL.max_allowed_packet")
        ).scalar()
        connection.execute(text(f"SET GLOBAL max_allowed_packet = {PACKET}"))
    try:
        yield
    finally:
        with engine.connect() as connection:
            connection.execute(text(f"SET GLOBAL max_allowed_packet = {original}"))
        engine.dispose()


def test_bulk_enqueue_fits_a_small_max_allowed_packet(
    db_url, test_prefix, small_packet
):
    # Created after the SET GLOBAL, so its connections start with the new limit.
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix, use_listen_notify=False)
    engine = create_database_engine(db_url)
    try:
        qc.create_tables()
        qc.register_job(PacketJob)
        jobs = qc.perform_all_later(
            [PacketJob.build("x" * ARGUMENT_BYTES) for _ in range(JOBS)]
        )
        assert len(jobs) == JOBS
        with engine.connect() as connection:
            stored = connection.execute(
                text(f"SELECT COUNT(*), MIN(LENGTH(arguments)) FROM {test_prefix}_jobs")
            ).one()
        assert stored[0] == JOBS
        assert stored[1] > ARGUMENT_BYTES
    finally:
        engine.dispose()
        qc.close()
