"""Dispatcher variant with graceful recovery on watchdog fire.

Builds on step 4: when the watchdog kills the child we wait for the
process to fully exit, drain the heartbeat channel one final time,
capture whatever stdout/stderr the child managed to flush before the
kill, then raise ``RecoveredHang`` carrying a ``PartialOutput``
snapshot the caller can inspect, log, or replay. The happy path is
unchanged from step 4 — ``dispatch_with_recovery`` returns the parsed
response and the beat list exactly as ``dispatch_with_watchdog`` did.
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Callable, List, Optional, Tuple

from subagent_dispatcher.dispatcher import (
    SubagentError,
    _parse_response,
    _resolve_script,
)
from subagent_dispatcher.dispatcher_watchdog import (
    _communicate_or_kill,
    _heartbeat_env,
    _kill_child,
    _make_observer,
    _spawn_with_channel,
)
from subagent_dispatcher.heartbeat import Heartbeat, HeartbeatChannel
from subagent_dispatcher.recovery import PartialOutput, RecoveredHang
from subagent_dispatcher.watchdog import HeartbeatWatchdog


def dispatch_with_recovery(
    task: dict,
    heartbeat_timeout: float,
    subagent_script: Optional[Path] = None,
    overall_timeout: Optional[float] = None,
    on_heartbeat: Optional[Callable[[Heartbeat], None]] = None,
    poll_interval: Optional[float] = None,
) -> Tuple[dict, List[Heartbeat]]:
    """Run a subagent round-trip and recover partial state on watchdog fire.

    Args:
        task: JSON-serializable dict describing the work.
        heartbeat_timeout: Max wall-clock seconds allowed between beats.
        subagent_script: Optional override path to the subagent entry script.
        overall_timeout: Hard wall-clock cap. ``None`` lets the watchdog be
            the only deadline.
        on_heartbeat: Optional per-beat callback, called in addition to the
            watchdog's own observer.
        poll_interval: How often the watchdog re-checks its deadline.

    Returns:
        ``(response, beats)`` — same shape as ``dispatch_with_watchdog``.

    Raises:
        RecoveredHang: When the watchdog fires. Carries a ``PartialOutput``
            with the captured stdout/stderr, the beats observed before kill,
            and the child's final returncode.
        subprocess.TimeoutExpired: When ``overall_timeout`` expires before
            the child finishes (the wall-clock cap fires before the
            watchdog does).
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
    started_at = time.monotonic()
    return _drive_with_recovery(
        proc=proc,
        request=request,
        channel=channel,
        watchdog=watchdog,
        overall_timeout=overall_timeout,
        on_heartbeat=on_heartbeat,
        started_at=started_at,
    )


def _drive_with_recovery(
    proc,
    request: str,
    channel: HeartbeatChannel,
    watchdog: HeartbeatWatchdog,
    overall_timeout: Optional[float],
    on_heartbeat: Optional[Callable[[Heartbeat], None]],
    started_at: float,
) -> Tuple[dict, List[Heartbeat]]:
    observer = _make_observer(watchdog, on_heartbeat)
    channel.start_reader(on_beat=observer)
    watchdog.start()
    stdout, stderr = _communicate_or_kill(proc, request, overall_timeout, channel)
    channel.join(timeout=1.0)
    channel.close()
    watchdog.stop()
    elapsed = time.monotonic() - started_at
    if watchdog.fired():
        raise _build_recovered_hang(
            watchdog=watchdog,
            stdout=stdout,
            stderr=stderr,
            proc=proc,
            channel=channel,
            elapsed=elapsed,
        )
    if proc.returncode != 0:
        raise SubagentError(
            f"subagent exited with code {proc.returncode}: {stderr.strip()}"
        )
    return _parse_response(stdout), channel.beats()


def _build_recovered_hang(
    watchdog: HeartbeatWatchdog,
    stdout: str,
    stderr: str,
    proc,
    channel: HeartbeatChannel,
    elapsed: float,
) -> RecoveredHang:
    state = watchdog.snapshot()
    partial = PartialOutput(
        stdout=stdout,
        stderr=stderr,
        beats=tuple(channel.beats()),
        last_beat=state.last_beat,
        returncode=proc.returncode,
        killed=True,
        elapsed=elapsed,
    )
    return RecoveredHang(
        timeout=watchdog.timeout,
        elapsed=state.elapsed,
        partial=partial,
    )


__all__ = [
    "dispatch_with_recovery",
]
