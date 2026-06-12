"""Dispatcher variant that pumps heartbeats from a side channel.

Builds on the step-1 round-trip pattern: spawn the subagent, ship one
JSON request to stdin, read one JSON response back from stdout. The
new wrinkle is a third inherited pipe over which the child emits
liveness beats while it is doing real work. A dedicated reader thread
drains the pipe so the dispatcher always sees the latest beat the
moment it arrives, even if the child is also writing to stdout.

The side channel is intentionally separate from stdout/stderr: a
chatty stdout cannot drown a heartbeat, and a hung heartbeat reader
cannot block stdout. Step 4 will hang a watchdog off the beat stream
to detect missed deadlines.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Callable, List, Optional, Tuple

from subagent_dispatcher.dispatcher import (
    SubagentError,
    _parse_response,
    _resolve_script,
)
from subagent_dispatcher.heartbeat import (
    HEARTBEAT_FD_ENV,
    Heartbeat,
    HeartbeatChannel,
)


def dispatch_with_heartbeat(
    task: dict,
    subagent_script: Optional[Path] = None,
    timeout: Optional[float] = None,
    on_heartbeat: Optional[Callable[[Heartbeat], None]] = None,
) -> Tuple[dict, List[Heartbeat]]:
    """Round-trip the subagent and collect every heartbeat it emitted.

    Args:
        task: JSON-serializable dict describing the work.
        subagent_script: Optional override path; defaults to the
            bundled ``subagent.py``.
        timeout: Wall-clock seconds for the whole round trip. ``None``
            waits indefinitely.
        on_heartbeat: Optional callback invoked from the reader thread
            for every beat the child emits.

    Returns:
        A ``(response, beats)`` tuple. ``response`` is the decoded
        JSON envelope from stdout; ``beats`` is the ordered list of
        every heartbeat received over the side channel.
    """
    script = _resolve_script(subagent_script)
    request = json.dumps(task) + "\n"
    channel = HeartbeatChannel()
    env = _heartbeat_env(channel)
    proc = _spawn_with_channel(script, channel, env)
    return _drive_to_completion(
        proc=proc,
        request=request,
        channel=channel,
        timeout=timeout,
        on_heartbeat=on_heartbeat,
    )


def _heartbeat_env(channel: HeartbeatChannel) -> dict:
    env = dict(os.environ)
    env[HEARTBEAT_FD_ENV] = channel.env_value()
    return env


def _spawn_with_channel(
    script: Path,
    channel: HeartbeatChannel,
    env: dict,
) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(script)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        pass_fds=(channel.write_fd,),
        env=env,
    )


def _drive_to_completion(
    proc: subprocess.Popen,
    request: str,
    channel: HeartbeatChannel,
    timeout: Optional[float],
    on_heartbeat: Optional[Callable[[Heartbeat], None]],
) -> Tuple[dict, List[Heartbeat]]:
    channel.start_reader(on_beat=on_heartbeat)
    stdout, stderr = _communicate_or_kill(proc, request, timeout, channel)
    channel.join(timeout=1.0)
    channel.close()
    if proc.returncode != 0:
        raise SubagentError(
            f"subagent exited with code {proc.returncode}: {stderr.strip()}"
        )
    return _parse_response(stdout), channel.beats()


def _communicate_or_kill(
    proc: subprocess.Popen,
    request: str,
    timeout: Optional[float],
    channel: HeartbeatChannel,
) -> Tuple[str, str]:
    try:
        return proc.communicate(input=request, timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        channel.close()
        raise
