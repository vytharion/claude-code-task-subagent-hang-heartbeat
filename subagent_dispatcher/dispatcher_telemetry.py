"""Dispatcher variant that logs a structured hang event before re-raising.

Builds on step 5: when ``dispatch_with_recovery`` raises
``RecoveredHang`` we package the postmortem into a ``HangEvent`` and
ship one JSON line through a caller-supplied ``TelemetryEmitter``, then
re-raise so the caller's exception-handling contract is unchanged. The
happy path runs straight through ``dispatch_with_recovery`` and never
touches the emitter — telemetry exists only to describe failure.

Step 6 tags the emitted event with the supervisor action that fired
(``"kill"`` — the only recovery this dispatcher drives today) so the
operator can tell at a glance whether the event describes a forced
kill or a future ``"warn"`` / ``"restart"`` outcome.
"""
from __future__ import annotations

from pathlib import Path
from typing import Callable, List, Optional, Tuple

from subagent_dispatcher.dispatcher_recovery import dispatch_with_recovery
from subagent_dispatcher.heartbeat import Heartbeat
from subagent_dispatcher.recovery import RecoveredHang
from subagent_dispatcher.telemetry import (
    SUPERVISOR_ACTION_KILL,
    HangEvent,
    TelemetryEmitter,
)


def dispatch_with_telemetry(
    task: dict,
    heartbeat_timeout: float,
    subagent_script: Optional[Path] = None,
    overall_timeout: Optional[float] = None,
    on_heartbeat: Optional[Callable[[Heartbeat], None]] = None,
    poll_interval: Optional[float] = None,
    emitter: Optional[TelemetryEmitter] = None,
) -> Tuple[dict, List[Heartbeat]]:
    """Run a subagent round-trip and log a hang event if the watchdog fires.

    Args:
        task: JSON-serializable dict describing the work.
        heartbeat_timeout: Max wall-clock seconds allowed between beats.
        subagent_script: Optional override path to the subagent entry
            script.
        overall_timeout: Hard wall-clock cap for the round trip.
        on_heartbeat: Optional per-beat callback, called in addition to
            the watchdog's own observer.
        poll_interval: Watchdog deadline-poll cadence.
        emitter: Telemetry sink. Defaults to a ``TelemetryEmitter`` that
            routes to the ``subagent_dispatcher.telemetry`` stdlib
            logger.

    Returns:
        ``(response, beats)`` — same shape as ``dispatch_with_recovery``.

    Raises:
        RecoveredHang: Re-raised after the hang event is emitted, so
            step-5 callers' exception contracts stay intact.
        SubagentError, subprocess.TimeoutExpired: Propagated unchanged
            from ``dispatch_with_recovery``.
    """
    sink = emitter if emitter is not None else TelemetryEmitter()
    try:
        return dispatch_with_recovery(
            task=task,
            heartbeat_timeout=heartbeat_timeout,
            subagent_script=subagent_script,
            overall_timeout=overall_timeout,
            on_heartbeat=on_heartbeat,
            poll_interval=poll_interval,
        )
    except RecoveredHang as err:
        sink.emit(
            HangEvent.from_recovered(
                task,
                err,
                supervisor_action=SUPERVISOR_ACTION_KILL,
            )
        )
        raise


__all__ = [
    "dispatch_with_telemetry",
]
