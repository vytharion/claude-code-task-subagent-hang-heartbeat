"""Dispatcher variant that enforces a heartbeat deadline via a watchdog.

Builds on the step-3 side-channel dispatcher: spawn the subagent, hand
it an inherited heartbeat pipe, then attach a watchdog whose
``on_timeout`` callback kills the child the moment the gap between
beats exceeds ``heartbeat_timeout``. When that happens ``communicate``
returns naturally (the child's pipes close on death), the channel
drains its tail, and we raise ``HeartbeatTimeout`` carrying the last
beat we saw so callers can tell *why* the round trip failed.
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
from subagent_dispatcher.watchdog import HeartbeatTimeout, HeartbeatWatchdog


def dispatch_with_watchdog(
    task: dict,
    heartbeat_timeout: float,
    subagent_script: Optional[Path] = None,
    overall_timeout: Optional[float] = None,
    on_heartbeat: Optional[Callable[[Heartbeat], None]] = None,
    poll_interval: Optional[float] = None,
) -> Tuple[dict, List[Heartbeat]]:
    """Run a subagent round-trip with a heartbeat-deadline watchdog.

    Args:
        task: JSON-serializable dict describing the work.
        heartbeat_timeout: Max wall-clock seconds allowed between beats.
            If no beat lands inside this window the watchdog kills the
            child and the call raises ``HeartbeatTimeout``.
        subagent_script: Optional override path to the subagent entry
            script. Defaults to the bundled ``subagent.py``.
        overall_timeout: Hard wall-clock cap for the whole round trip.
            ``None`` lets the watchdog be the only deadline.
        on_heartbeat: Optional callback invoked per beat. Runs in
            addition to the watchdog's own observer; do not assume
            ordering relative to the watchdog's bookkeeping.
        poll_interval: How often the watchdog re-checks its deadline.
            Defaults to ``min(0.05, heartbeat_timeout / 4)``.

    Raises:
        HeartbeatTimeout: When the gap between beats exceeds the budget.
        subprocess.TimeoutExpired: When ``overall_timeout`` expires
            before the child finishes.
        SubagentError: When the child exits non-zero or produces
            unparseable stdout (and the watchdog has not fired).
    """
    script = _resolve_script(subagent_script)
    request = json.dumps(task) + "\n"
    channel = HeartbeatChannel()
    env = _heartbeat_env(channel)
    proc = _spawn_with_channel(script, channel, env)
    watchdog = HeartbeatWatchdog(
        timeout=heartbeat_timeout,
        poll_interval=poll_interval,
        on_timeout=lambda _wd: _kill_child(proc),
    )
    return _drive_with_watchdog(
        proc=proc,
        request=request,
        channel=channel,
        watchdog=watchdog,
        overall_timeout=overall_timeout,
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


def _kill_child(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.kill()


def _drive_with_watchdog(
    proc: subprocess.Popen,
    request: str,
    channel: HeartbeatChannel,
    watchdog: HeartbeatWatchdog,
    overall_timeout: Optional[float],
    on_heartbeat: Optional[Callable[[Heartbeat], None]],
) -> Tuple[dict, List[Heartbeat]]:
    observer = _make_observer(watchdog, on_heartbeat)
    channel.start_reader(on_beat=observer)
    watchdog.start()
    stdout, stderr = _communicate_or_kill(proc, request, overall_timeout, channel)
    channel.join(timeout=1.0)
    channel.close()
    watchdog.stop()
    watchdog.raise_if_fired()
    if proc.returncode != 0:
        raise SubagentError(
            f"subagent exited with code {proc.returncode}: {stderr.strip()}"
        )
    return _parse_response(stdout), channel.beats()


def _make_observer(
    watchdog: HeartbeatWatchdog,
    on_heartbeat: Optional[Callable[[Heartbeat], None]],
) -> Callable[[Heartbeat], None]:
    def observer(beat: Heartbeat) -> None:
        watchdog.notice_beat(beat)
        if on_heartbeat is not None:
            on_heartbeat(beat)
    return observer


def _communicate_or_kill(
    proc: subprocess.Popen,
    request: str,
    overall_timeout: Optional[float],
    channel: HeartbeatChannel,
) -> Tuple[str, str]:
    try:
        return proc.communicate(input=request, timeout=overall_timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        channel.close()
        raise


__all__ = [
    "HeartbeatTimeout",
    "dispatch_with_watchdog",
]
