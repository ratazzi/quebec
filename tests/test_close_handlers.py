"""`close()` lets go of registered handlers, so one that refers back to the
Quebec instance does not keep it and its runtime alive."""

import gc
import weakref

import quebec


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
