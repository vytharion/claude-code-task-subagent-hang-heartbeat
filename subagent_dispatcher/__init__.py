"""Subagent dispatcher: a minimal subprocess + JSON IPC harness.

Lesson 1 ships the happy-path skeleton. Lesson 2 reproduces the
pipe-buffer hang. Lesson 3 adds a heartbeat protocol over an
inherited side-channel pipe. Lesson 4 hangs a watchdog off that
heartbeat stream so missed beats become bounded, observable failures
instead of silent hangs. Lesson 5 packages the partial stdout, beat
tail, and exit metadata into a ``RecoveredHang`` exception so a fired
round trip carries the evidence the caller needs to diagnose without
re-running. Lesson 6 wires that evidence to a structured-telemetry
emitter so every fired round trip writes one JSON line carrying the
task, beat timeline, captured streams, exit metadata, derived
``child_state`` / ``last_beat_age`` / ``supervisor_action`` triage
fields, all routed to a caller-supplied sink (default: stdlib
logging).
"""
from __future__ import annotations

from subagent_dispatcher.dispatcher import dispatch
from subagent_dispatcher.dispatcher_heartbeat import dispatch_with_heartbeat
from subagent_dispatcher.dispatcher_recovery import dispatch_with_recovery
from subagent_dispatcher.dispatcher_telemetry import dispatch_with_telemetry
from subagent_dispatcher.dispatcher_watchdog import dispatch_with_watchdog
from subagent_dispatcher.hang_repro import dispatch_naive
from subagent_dispatcher.heartbeat import (
    HEARTBEAT_FD_ENV,
    Heartbeat,
    HeartbeatChannel,
    HeartbeatEmitter,
    heartbeat_from_json,
    heartbeat_to_json,
)
from subagent_dispatcher.recovery import PartialOutput, RecoveredHang
from subagent_dispatcher.telemetry import (
    CHILD_STATE_EXITED_CLEAN,
    CHILD_STATE_EXITED_ERROR,
    CHILD_STATE_KILLED,
    CHILD_STATE_RUNNING,
    EVENT_HANG_RECOVERED,
    SUPERVISOR_ACTION_KILL,
    TELEMETRY_LOGGER,
    HangEvent,
    TelemetryEmitter,
)
from subagent_dispatcher.watchdog import (
    HeartbeatTimeout,
    HeartbeatWatchdog,
    WatchdogState,
)

__all__ = [
    "CHILD_STATE_EXITED_CLEAN",
    "CHILD_STATE_EXITED_ERROR",
    "CHILD_STATE_KILLED",
    "CHILD_STATE_RUNNING",
    "EVENT_HANG_RECOVERED",
    "HEARTBEAT_FD_ENV",
    "HangEvent",
    "Heartbeat",
    "HeartbeatChannel",
    "HeartbeatEmitter",
    "HeartbeatTimeout",
    "HeartbeatWatchdog",
    "PartialOutput",
    "RecoveredHang",
    "SUPERVISOR_ACTION_KILL",
    "TELEMETRY_LOGGER",
    "TelemetryEmitter",
    "WatchdogState",
    "dispatch",
    "dispatch_naive",
    "dispatch_with_heartbeat",
    "dispatch_with_recovery",
    "dispatch_with_telemetry",
    "dispatch_with_watchdog",
    "heartbeat_from_json",
    "heartbeat_to_json",
]
