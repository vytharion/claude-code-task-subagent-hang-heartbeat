"""Subagent dispatcher: a minimal subprocess + JSON IPC harness.

Lesson 1 ships the happy-path skeleton. Later lessons reproduce the
hang, add a heartbeat protocol, and graft on a watchdog.
"""
from __future__ import annotations

from subagent_dispatcher.dispatcher import dispatch
from subagent_dispatcher.hang_repro import dispatch_naive

__all__ = ["dispatch", "dispatch_naive"]
