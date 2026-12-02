"""Quebec's MySQL connections run at READ COMMITTED unless turned off.

Under InnoDB's default REPEATABLE READ, claims take gap locks on the ready
index and releasing a blocked job into that gap deadlocks against them.
"""

from __future__ import annotations

import pytest
import quebec
from sqlalchemy import text

from .helpers import create_database_engine


class IsolationWork(quebec.BaseClass):
    def perform(self, value):
        return None


@pytest.fixture
def mysql_url(db_url):
    if not db_url.startswith("mysql://"):
        pytest.skip("session isolation is set on MySQL only")
    return db_url


def _quebec_levels(db_url, test_prefix, **kwargs) -> set:
    """Isolation levels of the connections Quebec holds in the test's own
    database once it has enqueued and run a few jobs."""
    qc = quebec.Quebec(
        db_url, table_name_prefix=test_prefix, use_listen_notify=False, **kwargs
    )
    observer = create_database_engine(db_url)
    try:
        qc.create_tables()
        qc.register_job(IsolationWork)
        qc.perform_all_later([IsolationWork.build(value) for value in range(4)])
        for execution in qc.drain_batch(4):
            execution.perform()
        with observer.connect() as connection:
            levels = connection.execute(
                text(
                    "SELECT v.VARIABLE_VALUE "
                    "FROM performance_schema.variables_by_thread v "
                    "JOIN performance_schema.threads t USING (THREAD_ID) "
                    "WHERE v.VARIABLE_NAME = 'transaction_isolation' "
                    "AND t.PROCESSLIST_DB = DATABASE() "
                    "AND t.PROCESSLIST_ID <> CONNECTION_ID()"
                )
            ).scalars()
            levels = set(levels)
    finally:
        observer.dispose()
        qc.close()
    assert levels, "no Quebec connection found"
    return levels


def test_pooled_mysql_connections_use_read_committed(mysql_url, test_prefix):
    assert _quebec_levels(mysql_url, test_prefix) == {"READ-COMMITTED"}


def test_read_committed_can_be_turned_off(mysql_url, test_prefix):
    observer = create_database_engine(mysql_url)
    try:
        with observer.connect() as connection:
            server_level = connection.execute(
                text("SELECT @@GLOBAL.transaction_isolation")
            ).scalar()
    finally:
        observer.dispose()
    levels = _quebec_levels(mysql_url, test_prefix, mysql_read_committed=False)
    assert levels == {server_level}
