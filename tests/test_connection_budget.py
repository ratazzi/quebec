"""The supervisor warns when its fleet may outgrow the server's connections.

Each child process has its own pool, so a fleet can need more connections than
the server's max_connections even though every single pool is sized sensibly.
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
import uuid

import pytest
import quebec
from quebec.supervisor import Supervisor
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError

from .helpers import create_database_engine

QUEUE_YML = """
development:
  workers:
    - threads: 3
      processes: 2
    - threads: 7
"""
PLAN = {"worker": 3, "dispatcher": 1, "scheduler": 1}
# Only in the warnings; the debug line for a fleet that fits says otherwise.
WARNING = "database connections under load"


@pytest.fixture(autouse=True)
def queue_yml(monkeypatch, tmp_path):
    path = tmp_path / "queue.yml"
    path.write_text(QUEUE_YML)
    monkeypatch.setenv("QUEBEC_CONFIG", str(path))
    for name in (
        "QUEBEC_ENV",
        "QUEBEC_DB_MAX_CONNECTIONS",
        "QUEBEC_DB_MIN_CONNECTIONS",
        "QUEBEC_WORKER_THREADS",
    ):
        monkeypatch.delenv(name, raising=False)


def _check(db_url, test_prefix, plan=PLAN, **kwargs):
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix, **kwargs)
    try:
        return qc.check_connection_budget(plan)
    finally:
        qc.close()


def _skip_sqlite(db_url):
    if db_url.startswith("sqlite"):
        pytest.skip("SQLite has no connection limit")


def test_sqlite_has_no_budget(sqlite_url, test_prefix):
    assert _check(sqlite_url, test_prefix) is None


def test_estimate_follows_the_childrens_pools(db_url, test_prefix):
    _skip_sqlite(db_url)
    listeners = 3 if db_url.startswith("postgresql") else 0
    pools = 2 * (3 + 2) + (7 + 2) + 5 + 5

    estimate, free = _check(db_url, test_prefix)
    assert estimate == pools + listeners + 1
    assert free > 0
    # Without LISTEN/NOTIFY no worker keeps a connection outside its pool.
    estimate, _ = _check(db_url, test_prefix, use_listen_notify=False)
    assert estimate == pools + 1


def test_estimate_respects_configured_pool_bounds(db_url, test_prefix):
    _skip_sqlite(db_url)
    capped, _ = _check(
        db_url, test_prefix, use_listen_notify=False, db_max_connections=4
    )
    assert capped == 5 * 4 + 1
    # An explicit cap above what a process needs doesn't raise the estimate.
    roomy, _ = _check(
        db_url, test_prefix, use_listen_notify=False, db_max_connections=50
    )
    assert roomy == 2 * 5 + 9 + 5 + 5 + 1


def test_warns_only_when_the_fleet_does_not_fit(db_url, test_prefix, capfd):
    _skip_sqlite(db_url)
    estimate, free = _check(db_url, test_prefix, {"worker": 1})
    assert estimate <= free
    assert WARNING not in "".join(capfd.readouterr())

    estimate, free = _check(db_url, test_prefix, {"worker": 1000})
    assert estimate > free
    assert WARNING in "".join(capfd.readouterr())


@pytest.fixture
def ordinary_role(db_url):
    """A PostgreSQL login role without privileges: (admin engine, name, URL)."""
    if not db_url.startswith("postgresql"):
        pytest.skip("PostgreSQL roles")
    admin = create_engine(
        os.environ["TEST_POSTGRESQL_URL"], isolation_level="AUTOCOMMIT"
    )
    role = f"quebec_budget_{uuid.uuid4().hex[:8]}"
    try:
        with admin.connect() as connection:
            if not connection.execute(
                text(
                    "SELECT rolsuper OR rolcreaterole FROM pg_roles "
                    "WHERE rolname = current_user"
                )
            ).scalar_one():
                pytest.skip("the test user can't create roles")
            connection.execute(text(f"CREATE ROLE {role} LOGIN PASSWORD 'budget'"))
        try:
            url = make_url(db_url).set(username=role, password="budget")
            yield admin, role, url.render_as_string(hide_password=False)
        finally:
            with admin.connect() as connection:
                connection.execute(text(f"DROP ROLE {role}"))
    finally:
        admin.dispose()


def test_free_connections_exclude_other_users_sessions(
    db_url, test_prefix, ordinary_role
):
    """An ordinary PostgreSQL role can't see what kind of session others run."""
    admin, _, role_url = ordinary_role
    others = [create_database_engine(db_url).connect() for _ in range(5)]
    try:
        with admin.connect() as connection:
            available = connection.execute(
                text(
                    "SELECT current_setting('max_connections')::int "
                    "- current_setting('superuser_reserved_connections')::int"
                )
            ).scalar_one()
        _, free = _check(role_url, test_prefix)
        assert free <= available - len(others)
    finally:
        for connection in others:
            connection.close()
            connection.engine.dispose()


def test_warns_when_the_server_refuses_new_connections(
    test_prefix, ordinary_role, capfd
):
    """The check can't connect either then, which must not silence it."""
    admin, role, role_url = ordinary_role
    qc = quebec.Quebec(role_url, table_name_prefix=test_prefix)
    try:
        with admin.connect() as connection:
            connection.execute(text(f"ALTER ROLE {role} CONNECTION LIMIT 0"))
        _assert_refusal_is_reported(qc, capfd)
    finally:
        qc.close()


def _assert_refusal_is_reported(qc, capfd):
    estimate, free = qc.check_connection_budget(PLAN)
    assert (estimate > 0, free) == (True, 0)
    output = "".join(capfd.readouterr())
    assert WARNING in output
    assert "refusing new" in output


@pytest.fixture
def mysql_account(db_url):
    """A MySQL account with a connection limit: (admin connection, name, URL)."""
    if not db_url.startswith("mysql"):
        pytest.skip("MySQL accounts")
    url = make_url(db_url)
    user = f"quebec_{uuid.uuid4().hex[:8]}"
    engine = create_database_engine(db_url)
    try:
        with engine.connect() as admin:
            # The host the server sees us on: an anonymous account for that
            # host would take precedence over ours at '%'.
            host = admin.execute(text("SELECT USER()")).scalar_one().rpartition("@")[2]
            account = f"'{user}'@'{host}'"
            try:
                # Connections are counted only once the account has a limit.
                admin.execute(
                    text(
                        f"CREATE USER {account} IDENTIFIED BY 'budget' "
                        "WITH MAX_USER_CONNECTIONS 10"
                    )
                )
            except OperationalError as error:
                if error.orig.args[0] == 1227:  # ER_SPECIFIC_ACCESS_DENIED_ERROR
                    pytest.skip("the test user can't create accounts")
                raise
            try:
                admin.execute(text(f"GRANT ALL ON `{url.database}`.* TO {account}"))
                url = url.set(username=user, password="budget")
                yield admin, account, url.render_as_string(hide_password=False)
            finally:
                admin.execute(text(f"DROP USER {account}"))
    finally:
        engine.dispose()


def test_warns_when_a_mysql_account_is_out_of_connections(
    test_prefix, mysql_account, capfd
):
    admin, account, account_url = mysql_account
    qc = quebec.Quebec(account_url, table_name_prefix=test_prefix, db_max_connections=1)
    try:
        qc.create_tables()
        process_id = qc.register_supervisor()
        # The pool's connection now takes up the whole limit.
        admin.execute(text(f"ALTER USER {account} WITH MAX_USER_CONNECTIONS 1"))
        _assert_refusal_is_reported(qc, capfd)
        qc.heartbeat_process(process_id)
    finally:
        qc.close()


def test_free_connections_exclude_open_mysql_sessions(db_url, test_prefix):
    if not db_url.startswith("mysql"):
        pytest.skip("MySQL only")
    others = [create_database_engine(db_url).connect() for _ in range(5)]
    try:
        limit = others[0].execute(text("SELECT @@GLOBAL.max_connections")).scalar_one()
        _, free = _check(db_url, test_prefix)
        assert free <= limit - len(others)
    finally:
        for connection in others:
            connection.close()
            connection.engine.dispose()


# Forwards connections to the database until it reads a line on stdin. Later
# ones are accepted but never answered, like a server that stopped responding,
# and each is reported on stdout. A process of its own, because Quebec connects
# with the GIL held.
STALLING_PROXY = """
import asyncio, sys

stalling = False
stalled = []

async def forward(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()

async def serve(reader, writer):
    if stalling:
        stalled.append(writer)
        print("stalled", flush=True)
        return
    upstream = await asyncio.open_connection(sys.argv[1], int(sys.argv[2]))
    await asyncio.gather(forward(reader, upstream[1]), forward(upstream[0], writer))

async def main():
    global stalling
    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    print(server.sockets[0].getsockname()[1], flush=True)
    await asyncio.to_thread(sys.stdin.readline)
    stalling = True
    print("stalling", flush=True)
    await asyncio.Event().wait()

asyncio.run(main())
"""


@pytest.fixture
def stalling_proxy(db_url):
    """The proxy process and the database URL that goes through it."""
    _skip_sqlite(db_url)
    url = make_url(db_url)
    default_port = 5432 if db_url.startswith("postgresql") else 3306
    target = [url.host or "127.0.0.1", str(url.port or default_port)]
    proxy = subprocess.Popen(
        [sys.executable, "-c", STALLING_PROXY, *target],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    # Killing it ends any read from it, so a regression fails instead of hanging.
    watchdog = threading.Timer(30, proxy.kill)
    watchdog.start()
    try:
        port = int(proxy.stdout.readline())
        url = url.set(host="127.0.0.1", port=port)
        yield proxy, url.render_as_string(hide_password=False)
    finally:
        watchdog.cancel()
        proxy.kill()
        proxy.communicate()


def test_an_unresponsive_server_does_not_hold_up_startup(stalling_proxy, test_prefix):
    """The check gives up, and the supervisor's pool is still usable."""
    proxy, proxied_url = stalling_proxy
    # One connection: if the abandoned check kept it, the heartbeat would fail.
    qc = quebec.Quebec(
        proxied_url,
        table_name_prefix=test_prefix,
        db_max_connections=1,
        db_acquire_timeout=1,
    )
    try:
        qc.create_tables()
        process_id = qc.register_supervisor()
        proxy.stdin.write("stall\n")
        proxy.stdin.flush()
        assert proxy.stdout.readline() == "stalling\n"
        started = time.monotonic()
        with pytest.raises(RuntimeError, match="timed out"):
            qc.check_connection_budget(PLAN)
        assert time.monotonic() - started < 5
        # It was the check's own connection that got no answer.
        assert proxy.stdout.readline() == "stalled\n"
        qc.heartbeat_process(process_id)
    finally:
        qc.close()


def test_the_check_leaves_a_single_connection_pool_usable(db_url, test_prefix):
    _skip_sqlite(db_url)
    qc = quebec.Quebec(
        db_url,
        table_name_prefix=test_prefix,
        db_max_connections=1,
        db_acquire_timeout=1,
    )
    try:
        qc.create_tables()
        process_id = qc.register_supervisor()
        for _ in range(3):
            assert qc.check_connection_budget(PLAN) is not None
            qc.heartbeat_process(process_id)
    finally:
        qc.close()


class _StopStart(Exception):
    pass


@pytest.mark.parametrize("fails", [False, True])
def test_supervisor_checks_before_forking(monkeypatch, fails):
    """It checks its plan before any fork, and a failed check is ignored."""
    calls = []

    class FakeQuebec:
        def register_supervisor(self):
            return 1

        def check_connection_budget(self, plan):
            calls.append(("check", plan))
            if fails:
                raise RuntimeError("no database")

        def __getattr__(self, name):
            return lambda *args, **kwargs: None

    def fork_child(self, role, index):
        calls.append(("fork", role))
        raise _StopStart

    monkeypatch.setattr(Supervisor, "_fork_child", fork_child)
    monkeypatch.setattr(Supervisor, "_install_signal_handlers", lambda self: None)
    monkeypatch.setattr(Supervisor, "_setup_cgroup_root", lambda self: None)
    monkeypatch.setattr("quebec.supervisor._active_supervisor", None)
    supervisor = Supervisor(FakeQuebec(), {"worker": 2})
    with pytest.raises(_StopStart):
        supervisor.start()
    assert calls[:2] == [("check", {"worker": 2}), ("fork", "worker")]
