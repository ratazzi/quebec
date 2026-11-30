"""A supervised child sizes its connection pool for its role.

As in Solid Queue, where a process's pool is sized to its threads
(`threads <= pool - 2`), a worker child gets `threads + 2` connections and a
dispatcher or scheduler a few. Left at the 300 default, each child's pool grew
whenever acquires queued up and then held the idle connections, so a few
workers could take every server connection and starve the others.
"""

from __future__ import annotations

import os

import pytest
import quebec

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork()"),
    pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning"),
]

QUEUE_YML = """
development:
  workers:
    - threads: 3
      processes: 2
    - threads: 7
"""


def _pool_size_in_child(qc: quebec.Quebec, *args) -> int | None:
    """Fork, rebuild the pool the way a supervised child does, report its size."""
    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        code = 1
        try:
            os.close(read_fd)
            qc.reset_after_fork(*args)
            os.write(write_fd, repr(qc._db_max_connections).encode())
            code = 0
        finally:
            os._exit(code)
    os.close(write_fd)
    with os.fdopen(read_fd) as reader:
        reported = reader.read()
    _, status = os.waitpid(child, 0)
    assert os.waitstatus_to_exitcode(status) == 0, "child failed to rebuild its pool"
    return eval(reported)  # noqa: S307 - repr of an int or None from our own child


@pytest.fixture
def queue_yml(monkeypatch, tmp_path):
    path = tmp_path / "queue.yml"
    path.write_text(QUEUE_YML)
    monkeypatch.setenv("QUEBEC_CONFIG", str(path))
    monkeypatch.delenv("QUEBEC_ENV", raising=False)
    monkeypatch.delenv("QUEBEC_DB_MAX_CONNECTIONS", raising=False)
    monkeypatch.delenv("QUEBEC_WORKER_THREADS", raising=False)


def _quebec(db_url: str, test_prefix: str, **kwargs) -> quebec.Quebec:
    return quebec.Quebec(db_url, table_name_prefix=test_prefix, **kwargs)


def _is_sqlite(db_url: str) -> bool:
    return db_url.startswith("sqlite")


def test_children_size_their_pool_for_their_role(queue_yml, db_url, test_prefix):
    qc = _quebec(db_url, test_prefix)
    try:
        if _is_sqlite(db_url):
            # SQLite keeps its single connection whatever the role.
            assert _pool_size_in_child(qc, "worker", 2) == 1
            return
        assert _pool_size_in_child(qc, "worker", 0) == 3 + 2
        assert _pool_size_in_child(qc, "worker", 1) == 3 + 2
        assert _pool_size_in_child(qc, "worker", 2) == 7 + 2
        assert _pool_size_in_child(qc, "dispatcher", 0) == 5
        assert _pool_size_in_child(qc, "scheduler", 0) == 5
        # Without a role, the configured pool is kept.
        assert _pool_size_in_child(qc) == 300
    finally:
        qc.close()


def test_explicit_worker_threads_size_the_pool(queue_yml, db_url, test_prefix):
    if _is_sqlite(db_url):
        pytest.skip("SQLite keeps its single connection")
    qc = _quebec(db_url, test_prefix, worker_threads=4)
    try:
        assert _pool_size_in_child(qc, "worker", 2) == 4 + 2
    finally:
        qc.close()


def test_explicit_pool_size_is_kept(queue_yml, db_url, test_prefix):
    if _is_sqlite(db_url):
        pytest.skip("SQLite keeps its single connection")
    qc = _quebec(db_url, test_prefix, db_max_connections=50)
    try:
        assert _pool_size_in_child(qc, "worker", 2) == 50
        assert _pool_size_in_child(qc, "dispatcher", 0) == 50
    finally:
        qc.close()


def test_explicit_minimum_raises_the_computed_cap(queue_yml, db_url, test_prefix):
    # Only the 300 default is replaced: a minimum the user set still holds.
    if _is_sqlite(db_url):
        pytest.skip("SQLite keeps its single connection")
    qc = _quebec(db_url, test_prefix, worker_threads=3, db_min_connections=12)
    try:
        assert _pool_size_in_child(qc, "worker", 0) == 12
        assert _pool_size_in_child(qc, "dispatcher", 0) == 12
    finally:
        qc.close()
