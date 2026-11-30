"""A claim that commits but whose reply is lost goes back to ready.

When the server dies between committing a claim and answering it, the worker
sees an error while the rows sit in claimed_executions under its own, still
heartbeating, process: no thread got them and no orphan sweep looks at them.
The worker finds them again by the stamp its claim wrote and puts them back.

A protocol proxy between the worker and PostgreSQL reproduces that exact
moment: it lets one claim that returned rows run to ReadyForQuery, so the
server has committed it, then drops the reply and closes the connection.
"""

from __future__ import annotations

import os
import signal
import socket
import struct
import threading
import time

import pytest
import quebec
from sqlalchemy import make_url, text

from .helpers import create_database_engine, wait_until

JOBS = 12
SHUTDOWN_GRACE = 30.0

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork()"),
    pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning"),
]


class LostReplyJob(quebec.BaseClass):
    def perform(self, marker_dir: str, i: int) -> None:
        with open(os.path.join(marker_dir, f"ran-{i}"), "a") as marker:
            marker.write("x")


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    return data


class LostReplyProxy:
    """Forwards PostgreSQL connections, and cuts the first single-statement
    claim that returns rows after the server has committed it."""

    def __init__(self, upstream: tuple[str, int]) -> None:
        self.upstream = upstream
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.cut = threading.Event()
        self._lock = threading.Lock()
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            server = socket.create_connection(self.upstream)
            _Session(self, client, server).start()

    def close(self) -> None:
        self.listener.close()


class _Session:
    def __init__(self, proxy: LostReplyProxy, client, server) -> None:
        self.proxy, self.client, self.server = proxy, client, server
        self.claim_statements: set[bytes] = set()
        self.claim_pending = threading.Event()

    def start(self) -> None:
        threading.Thread(target=self._upstream, daemon=True).start()
        threading.Thread(target=self._downstream, daemon=True).start()

    def _close(self) -> None:
        # shutdown() first: on Linux, close() alone neither sends FIN nor
        # wakes the other relay thread blocked in recv() on the same socket,
        # so the worker would wait on the cut connection forever.
        for sock in (self.client, self.server):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def _upstream(self) -> None:
        """Client to server. The startup packet has no type byte."""
        try:
            (length,) = struct.unpack("!I", _recv_exact(self.client, 4))
            self.server.sendall(struct.pack("!I", length) + _recv_exact(self.client, length - 4))
            while True:
                kind = _recv_exact(self.client, 1)
                (length,) = struct.unpack("!I", _recv_exact(self.client, 4))
                body = _recv_exact(self.client, length - 4)
                if kind == b"P":  # Parse: statement name, query text
                    name, query = body.split(b"\0")[:2]
                    if b"WITH picked AS" in query:
                        self.claim_statements.add(name)
                        if name == b"":
                            self.claim_pending.set()
                elif kind == b"B":  # Bind: portal name, statement name
                    statement = body.split(b"\0")[1]
                    if statement in self.claim_statements and not self.proxy.cut.is_set():
                        self.claim_pending.set()
                self.server.sendall(kind + struct.pack("!I", length) + body)
        except (ConnectionError, OSError):
            self._close()

    def _downstream(self) -> None:
        """Server to client. Holds back a claim's reply until ReadyForQuery,
        then either forwards it or, once, drops it and closes."""
        held = b""
        rows = False
        try:
            while True:
                kind = _recv_exact(self.server, 1)
                (length,) = struct.unpack("!I", _recv_exact(self.server, 4))
                message = kind + struct.pack("!I", length) + _recv_exact(self.server, length - 4)
                if not self.claim_pending.is_set():
                    self.client.sendall(message)
                    continue
                held += message
                rows = rows or kind == b"D"
                if kind != b"Z":
                    continue
                self.claim_pending.clear()
                with self.proxy._lock:
                    cut = rows and not self.proxy.cut.is_set()
                    if cut:
                        self.proxy.cut.set()
                if cut:
                    self._close()
                    return
                self.client.sendall(held)
                held, rows = b"", False
        except (ConnectionError, OSError):
            self._close()


def test_a_claim_whose_reply_is_lost_goes_back_to_ready(db_url, test_prefix, tmp_path) -> None:
    if not db_url.startswith("postgres"):
        pytest.skip("the single-statement claim runs on PostgreSQL")
    url = make_url(db_url)
    proxy = LostReplyProxy((url.host or "127.0.0.1", url.port or 5432))
    proxied = url.set(host="127.0.0.1", port=proxy.port).update_query_dict(
        {"sslmode": "disable"}
    )

    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    assert qc.create_tables()
    qc.register_job(LostReplyJob)
    for i in range(JOBS):
        LostReplyJob.perform_later(qc, str(tmp_path), i)

    child = os.fork()
    if child == 0:
        try:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            worker_qc = quebec.Quebec(
                proxied.render_as_string(hide_password=False),
                table_name_prefix=test_prefix,
                worker_threads=2,
                worker_polling_interval=0.05,
            )
            worker_qc.register_job(LostReplyJob)
            worker_qc.run(spawn=["worker"], create_tables=False)
            os._exit(0)
        except BaseException:  # noqa: BLE001 - must not unwind into pytest
            os._exit(1)

    engine = create_database_engine(db_url, readonly=True)

    def settled() -> bool:
        with engine.connect() as conn:
            left = conn.execute(
                text(
                    f"SELECT (SELECT COUNT(*) FROM {test_prefix}_ready_executions)"
                    f" + (SELECT COUNT(*) FROM {test_prefix}_claimed_executions)"
                )
            ).scalar()
        return left == 0 and len(list(tmp_path.glob("ran-*"))) == JOBS

    try:
        wait_until(proxy.cut.is_set, timeout=20, message="no claim reply was cut")
        wait_until(
            settled,
            timeout=30,
            interval=0.1,
            message="a claim whose reply was lost stayed claimed",
        )
        runs = {p.name: p.read_text() for p in tmp_path.glob("ran-*")}
        assert all(count == "x" for count in runs.values()), f"a job ran twice: {runs}"
    finally:
        engine.dispose()
        os.kill(child, signal.SIGTERM)
        deadline = time.monotonic() + SHUTDOWN_GRACE
        while time.monotonic() < deadline:
            waited, _status = os.waitpid(child, os.WNOHANG)
            if waited == child:
                break
            time.sleep(0.05)
        else:
            os.kill(child, signal.SIGKILL)
            os.waitpid(child, 0)
        proxy.close()
        qc.close()
