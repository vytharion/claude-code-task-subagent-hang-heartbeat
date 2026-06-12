"""Wait-then-read dispatcher kept as a deadlock demonstration.

Uses ``proc.wait()`` before reading stdout instead of streaming the
pipe concurrently. When the child writes more bytes than the OS pipe
buffer can hold the child blocks on its next write, the parent blocks
in ``wait``, and neither process makes progress. The ``timeout``
argument exists solely so callers can bound the deadlock window
instead of freezing forever.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Optional

from subagent_dispatcher.dispatcher import (
    SubagentError,
    _parse_response,
    _resolve_script,
)


def dispatch_naive(
    task: dict,
    subagent_script: Optional[Path] = None,
    timeout: Optional[float] = None,
) -> dict:
    """Spawn the subagent, then wait-then-read. Deadlocks on noisy output.

    Args:
        task: The JSON-serializable task dict.
        subagent_script: Optional override path to the subagent entry
            script. Defaults to the bundled ``subagent.py``.
        timeout: Wall-clock seconds before ``proc.wait`` gives up.
            ``None`` waits forever — the literal unbounded-wait branch
            of the hang. A finite value bounds the deadlock window so
            the caller can observe ``TimeoutExpired`` instead of hanging.

    Raises:
        subprocess.TimeoutExpired: When the child blocks on stdout and
            the configured ``timeout`` elapses. The child is killed and
            reaped before the exception propagates.
        SubagentError: On non-zero exit or unparseable stdout.
    """
    script = _resolve_script(subagent_script)
    request = json.dumps(task) + "\n"
    proc = subprocess.Popen(
        [sys.executable, str(script)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    _send_request(proc, request)
    _wait_or_kill(proc, timeout)
    stdout, stderr = proc.stdout.read(), proc.stderr.read()
    if proc.returncode != 0:
        raise SubagentError(
            f"subagent exited with code {proc.returncode}: {stderr.strip()}"
        )
    return _parse_response(stdout)


def _send_request(proc: subprocess.Popen, request: str) -> None:
    assert proc.stdin is not None
    proc.stdin.write(request)
    proc.stdin.close()


def _wait_or_kill(proc: subprocess.Popen, timeout: Optional[float]) -> None:
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        raise
