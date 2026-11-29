"""`close()` lets go of registered handlers, so one that refers back to the
Quebec instance does not keep it and its runtime alive."""

import gc
import subprocess
import sys
import textwrap
import weakref

import quebec

MARKS = ("finalized", "closed")


class Handler:
    def __call__(self, *args) -> None:
        pass


def test_close_releases_registered_handlers(db_url, test_prefix) -> None:
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    refs = []
    for register in (
        qc.on_start,
        qc.on_stop,
        qc.on_shutdown,
        qc.on_worker_start,
        qc.on_worker_stop,
    ):
        handler = Handler()
        handler.qc = qc  # The cycle a closure over `qc` creates.
        register(handler)
        refs.append(weakref.ref(handler))
    del handler

    qc.close()
    gc.collect()

    assert [ref() for ref in refs] == [None] * len(refs)


def test_a_stop_handler_can_close_the_instance(db_url, test_prefix) -> None:
    """Handlers run outside the lock on their list: `close()` clears that list
    and must not wait for the invocation that called it."""
    script = textwrap.dedent(
        """
        import sys
        import quebec

        qc = quebec.Quebec(sys.argv[1], table_name_prefix=sys.argv[2])
        qc.on_stop(qc.close)
        qc.invoke_stop_handlers()
        print("closed")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, db_url, test_prefix],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "closed" in result.stdout


def test_a_handler_finalizer_can_use_the_instance(db_url, test_prefix) -> None:
    """Releasing the handlers in `close()` may run their finalizers, which
    must be free to use the handler lists again."""
    script = textwrap.dedent(
        """
        import sys
        import quebec

        qc = quebec.Quebec(sys.argv[1], table_name_prefix=sys.argv[2])

        class Handler:
            def __call__(self):
                pass

            def __del__(self):
                qc.invoke_stop_handlers()
                print("finalized", flush=True)

        qc.on_stop(Handler())
        qc.close()
        print("closed")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, db_url, test_prefix],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    marks = [line for line in result.stdout.splitlines() if line in MARKS]
    assert marks == ["finalized", "closed"]
