"""Hang reproduction tests for the wait-then-read dispatcher.

The naive dispatcher waits for the child to exit before draining
stdout. When the child writes more bytes than the OS pipe buffer can
hold (~16 KiB on macOS, ~64 KiB on Linux), the child blocks on its
next write, the parent blocks in ``wait``, and the harness deadlocks.
The hang is asserted by passing a small ``timeout`` and observing
``TimeoutExpired``.
"""
from __future__ import annotations

import subprocess
import time
from pathlib import Path

import pytest

from subagent_dispatcher import dispatch, dispatch_naive
from subagent_dispatcher.dispatcher import SubagentError

HANG_TIMEOUT_SECONDS = 1.5
SLOW_SCRIPT = (
    "import sys, time\n"
    "sys.stdin.readline()\n"
    "time.sleep(30)\n"
    "sys.stdout.write('never\\n')\n"
    "sys.stdout.flush()\n"
)


def test_naive_dispatch_succeeds_on_small_output():
    response = dispatch_naive({"kind": "echo", "payload": "tiny"}, timeout=5.0)
    assert response == {"status": "ok", "result": "tiny"}


def test_healthy_dispatch_drains_noisy_child():
    """The communicate-based dispatcher concurrently drains the pipe."""
    response = dispatch(
        {"kind": "noisy", "payload": 200},
        timeout=10.0,
    )
    assert response == {"status": "ok", "result": "done"}


def test_naive_dispatch_deadlocks_on_noisy_child():
    """200 lines of ~525 bytes overruns any pipe buffer we will meet."""
    start = time.monotonic()
    with pytest.raises(subprocess.TimeoutExpired):
        dispatch_naive(
            {"kind": "noisy", "payload": 200},
            timeout=HANG_TIMEOUT_SECONDS,
        )
    elapsed = time.monotonic() - start
    assert elapsed >= HANG_TIMEOUT_SECONDS
    assert elapsed < HANG_TIMEOUT_SECONDS + 5.0


def test_naive_dispatch_deadlocks_on_silent_child(tmp_path: Path):
    """The unbounded-wait branch: child is alive but produces nothing."""
    slow = tmp_path / "slow_child.py"
    slow.write_text(SLOW_SCRIPT)
    with pytest.raises(subprocess.TimeoutExpired):
        dispatch_naive(
            {"kind": "echo", "payload": "stall"},
            subagent_script=slow,
            timeout=HANG_TIMEOUT_SECONDS,
        )


def test_naive_dispatch_surfaces_nonzero_exit(tmp_path: Path):
    """Even the broken dispatcher must classify a child crash as SubagentError."""
    broken = tmp_path / "broken_child.py"
    broken.write_text(
        "import sys\n"
        "sys.stderr.write('kaboom\\n')\n"
        "raise SystemExit(3)\n"
    )
    with pytest.raises(SubagentError) as excinfo:
        dispatch_naive(
            {"kind": "echo", "payload": "x"},
            subagent_script=broken,
            timeout=5.0,
        )
    assert "kaboom" in str(excinfo.value)
