"""Tests for the lesson-1 dispatcher happy path."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from subagent_dispatcher.dispatcher import (
    DEFAULT_SUBAGENT_SCRIPT,
    SubagentError,
    dispatch,
)


def test_echo_task_round_trip():
    response = dispatch({"kind": "echo", "payload": "hello"})
    assert response == {"status": "ok", "result": "hello"}


def test_upper_task_round_trip():
    response = dispatch({"kind": "upper", "payload": "ping"})
    assert response == {"status": "ok", "result": "PING"}


def test_reverse_task_round_trip():
    response = dispatch({"kind": "reverse", "payload": "abcd"})
    assert response == {"status": "ok", "result": "dcba"}


def test_unknown_kind_returns_structured_error():
    response = dispatch({"kind": "spelunk", "payload": "n/a"})
    assert response["status"] == "error"
    assert "spelunk" in response["error"]


def test_default_subagent_script_exists():
    assert DEFAULT_SUBAGENT_SCRIPT.is_file()


def test_subagent_invocation_via_subprocess_directly():
    """Sanity-check the IPC wire format without going through the dispatcher."""
    request = json.dumps({"kind": "echo", "payload": "wire"}) + "\n"
    completed = subprocess.run(
        [sys.executable, str(DEFAULT_SUBAGENT_SCRIPT)],
        input=request,
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    last_line = completed.stdout.strip().splitlines()[-1]
    assert json.loads(last_line) == {"status": "ok", "result": "wire"}


def test_dispatcher_raises_on_nonzero_exit(tmp_path: Path):
    """A subagent that crashes surfaces as SubagentError, not a silent return."""
    broken = tmp_path / "broken_subagent.py"
    broken.write_text(
        "import sys\n"
        "sys.stderr.write('boom\\n')\n"
        "raise SystemExit(2)\n"
    )
    with pytest.raises(SubagentError) as excinfo:
        dispatch({"kind": "echo", "payload": "x"}, subagent_script=broken)
    assert "boom" in str(excinfo.value)
