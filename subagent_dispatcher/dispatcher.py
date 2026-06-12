"""Parent-side dispatcher.

The dispatcher spawns a subagent subprocess, writes one JSON object to
its stdin, then reads one JSON object back from its stdout. That is the
entire IPC contract for lesson 1 — one request in, one response out,
newline-delimited, UTF-8.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Optional

DEFAULT_SUBAGENT_SCRIPT = Path(__file__).parent / "subagent.py"


class SubagentError(RuntimeError):
    """Raised when the subagent exits non-zero or produces unparseable output."""


def _resolve_script(subagent_script: Optional[Path]) -> Path:
    if subagent_script is None:
        return DEFAULT_SUBAGENT_SCRIPT
    return Path(subagent_script)


def _parse_response(stdout: str) -> dict:
    lines = [line for line in stdout.splitlines() if line.strip()]
    if not lines:
        raise SubagentError("subagent produced no output")
    return json.loads(lines[-1])


def dispatch(
    task: dict,
    subagent_script: Optional[Path] = None,
    timeout: Optional[float] = None,
) -> dict:
    """Run a single subagent round-trip and return the parsed response.

    Args:
        task: A JSON-serializable dict describing the work to do. The
            subagent reads it from stdin.
        subagent_script: Optional override path to the subagent entry
            script. Defaults to the bundled `subagent.py`.
        timeout: Wall-clock timeout in seconds. None waits indefinitely
            (this is the seed of the hang we will fix in lesson 4).

    Returns:
        The decoded JSON dict the subagent wrote to stdout.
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
    stdout, stderr = proc.communicate(input=request, timeout=timeout)
    if proc.returncode != 0:
        raise SubagentError(
            f"subagent exited with code {proc.returncode}: {stderr.strip()}"
        )
    return _parse_response(stdout)
