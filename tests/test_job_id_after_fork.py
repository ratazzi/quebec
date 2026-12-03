"""Job ids stay unique across fork.

Since rand 0.9 the thread-local generator behind job ids is not reseeded
after `fork`, so a thread that made ids before forking would hand the child
the same generator state, and parent and child would produce the same ids.
"""

from __future__ import annotations

import os

import pytest
import quebec

pytestmark = [
    pytest.mark.skipif(not hasattr(os, "fork"), reason="requires os.fork()"),
    pytest.mark.filterwarnings("ignore:.*multi-threaded.*fork:DeprecationWarning"),
]


class IdJob(quebec.BaseClass):
    def perform(self, value):
        return None


def _ids(qc: quebec.Quebec, count: int) -> list[str]:
    return [IdJob.perform_later(qc, i).active_job_id for i in range(count)]


def test_parent_and_child_do_not_repeat_job_ids(tmp_path) -> None:
    qc = quebec.Quebec(f"sqlite:///{tmp_path / 'ids.db'}?mode=rwc")
    qc.create_tables()
    qc.register_job(IdJob)
    _ids(qc, 1)  # the generator now has state that fork would copy

    read_fd, write_fd = os.pipe()
    child = os.fork()
    if child == 0:
        code = 1
        try:
            os.close(read_fd)
            qc.reset_after_fork()
            os.write(write_fd, " ".join(_ids(qc, 5)).encode())
            code = 0
        finally:
            os._exit(code)
    os.close(write_fd)
    with os.fdopen(read_fd) as reader:
        child_ids = reader.read().split()
    _, status = os.waitpid(child, 0)
    assert os.waitstatus_to_exitcode(status) == 0, "child failed to enqueue"

    parent_ids = _ids(qc, 5)

    assert len(child_ids) == 5
    assert not set(parent_ids) & set(child_ids), (parent_ids, child_ids)
