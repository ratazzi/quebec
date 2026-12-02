"""`qc.run()` in supervisor mode waits for its children as long as configured.

The supervisor SIGKILLs whatever is still running once `shutdown_timeout`
expires, and the jobs those children held are marked failed. `run()` built the
Supervisor without passing the configured value, so it always used the 5s
default however long the user had allowed.
"""

from __future__ import annotations

import pytest

import quebec
import quebec.supervisor


class _CapturingSupervisor:
    created: list = []

    def __init__(self, qc, plan, **kwargs):
        self.created.append(kwargs)

    def start(self):
        pass


@pytest.fixture
def captured(monkeypatch):
    _CapturingSupervisor.created = []
    monkeypatch.setenv("QUEBEC_SUPERVISOR", "1")
    monkeypatch.setattr(quebec.supervisor, "Supervisor", _CapturingSupervisor)
    monkeypatch.setattr(
        quebec.Quebec, "supervisor_plan_from_config", lambda self: {"worker": 1}
    )
    return _CapturingSupervisor.created


def test_run_passes_the_configured_shutdown_timeout(captured, db_url, test_prefix):
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix, shutdown_timeout=60)
    try:
        assert qc.shutdown_timeout == 60.0
        qc.run()
    finally:
        qc.close()
    assert [kwargs["shutdown_timeout"] for kwargs in captured] == [60.0]


def test_run_keeps_solid_queues_default(captured, db_url, test_prefix):
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    try:
        qc.run()
    finally:
        qc.close()
    assert [kwargs["shutdown_timeout"] for kwargs in captured] == [5.0]


def test_run_passes_the_timeout_from_the_environment(
    captured, monkeypatch, db_url, test_prefix
):
    monkeypatch.setenv("QUEBEC_SHUTDOWN_TIMEOUT", "45")
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    try:
        assert qc.shutdown_timeout == 45.0
        qc.run()
    finally:
        qc.close()
    assert [kwargs["shutdown_timeout"] for kwargs in captured] == [45.0]
