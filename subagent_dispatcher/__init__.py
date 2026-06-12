"""Subagent dispatcher: a minimal subprocess + JSON IPC harness.

Lesson 1 ships the happy-path skeleton. Lesson 2 reproduces the
pipe-buffer hang. Lesson 3 adds a heartbeat protocol over an
inherited side-channel pipe. Later lessons will graft a watchdog on
top.
"""
from __future__ import annotations

from subagent_dispatcher.dispatcher import dispatch
from subagent_dispatcher.dispatcher_heartbeat import dispatch_with_heartbeat
from subagent_dispatcher.hang_repro import dispatch_naive
from subagent_dispatcher.heartbeat import (
    HEARTBEAT_FD_ENV,
    Heartbeat,
    HeartbeatChannel,
    HeartbeatEmitter,
    heartbeat_from_json,
    heartbeat_to_json,
)

__all__ = [
    "HEARTBEAT_FD_ENV",
    "Heartbeat",
    "HeartbeatChannel",
    "HeartbeatEmitter",
    "dispatch",
    "dispatch_naive",
    "dispatch_with_heartbeat",
    "heartbeat_from_json",
    "heartbeat_to_json",
]
