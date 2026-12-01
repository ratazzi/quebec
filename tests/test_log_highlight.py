"""Console logs highlight Quebec's own values while job text stays escaped.

Logging is set up once per process at import, so each case runs in a child
interpreter with its own QUEBEC_COLOR / QUEBEC_LOG_FORMAT.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap

import pytest

SCRIPT = textwrap.dedent(
    """
    import sys
    import quebec

    class EvilJob(quebec.BaseClass):
        def perform(self, text):
            raise RuntimeError(text)

    class OkJob(quebec.BaseClass):
        def perform(self):
            pass

    qc = quebec.Quebec(f"sqlite:///{sys.argv[1]}?mode=rwc")
    qc.create_tables()
    qc.register_job(EvilJob)
    qc.register_job(OkJob)
    OkJob.perform_later(qc)
    EvilJob.perform_later(qc, "evil \\x1b[31mRED\\x1b[0m text")
    for execution in qc.drain_batch(5):
        execution.perform()
    """
)

PURPLE = "\x1b[95m"


def run_logged(tmp_path, color: str, fmt: str = "console") -> str:
    env = {
        **os.environ,
        "QUEBEC_COLOR": color,
        "QUEBEC_LOG_FORMAT": fmt,
        "RUST_LOG": "info",
    }
    proc = subprocess.run(
        [sys.executable, "-c", SCRIPT, str(tmp_path / "log.db")],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout + proc.stderr


def executed_line(output: str) -> str:
    return next(line for line in output.splitlines() if "executed in" in line)


def test_coloured_console_highlights_the_duration_and_escapes_job_text(tmp_path):
    output = run_logged(tmp_path, "always")

    assert PURPLE in executed_line(output)
    assert "\x1b[31mRED" not in output
    assert "\\x1b[31mRED" in output


@pytest.mark.parametrize(
    ("color", "fmt"), [("never", "console"), ("always", "json"), ("always", "logfmt")]
)
def test_other_outputs_keep_plain_text(tmp_path, color, fmt):
    output = run_logged(tmp_path, color, fmt)

    assert "executed in: " in executed_line(output)
    assert PURPLE not in output
    assert "" not in output
