"""Graceful-recovery types for the watchdog dispatcher.

Step 4's dispatcher killed a wedged child the moment the watchdog
fired and surfaced ``HeartbeatTimeout`` with the last beat we saw, but
threw away every stdout byte and every heartbeat the child managed to
ship before the kill. Step 5 stops throwing that evidence away. The
dispatcher packages the stdout, stderr, beat tail, exit metadata, and
wall-clock elapsed into a frozen ``PartialOutput`` snapshot, then
raises ``RecoveredHang`` — a subclass of ``HeartbeatTimeout`` — so
callers who only catch the step-4 type still catch the step-5 one,
while callers who want the partial state read ``err.partial``.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

from subagent_dispatcher.heartbeat import Heartbeat
from subagent_dispatcher.watchdog import HeartbeatTimeout


@dataclass(frozen=True)
class PartialOutput:
    """Everything the dispatcher captured before the watchdog killed the child."""

    stdout: str
    stderr: str
    beats: Tuple[Heartbeat, ...]
    last_beat: Optional[Heartbeat]
    returncode: Optional[int]
    killed: bool
    elapsed: float

    def stdout_lines(self) -> List[str]:
        return [line for line in self.stdout.splitlines() if line.strip()]

    def stderr_lines(self) -> List[str]:
        return [line for line in self.stderr.splitlines() if line.strip()]

    def beat_count(self) -> int:
        return len(self.beats)

    def last_status(self) -> Optional[str]:
        if self.last_beat is None:
            return None
        return self.last_beat.status

    def stdout_bytes(self) -> int:
        return len(self.stdout.encode("utf-8"))


class RecoveredHang(HeartbeatTimeout):
    """HeartbeatTimeout enriched with the partial output captured at kill time."""

    def __init__(
        self,
        timeout: float,
        elapsed: float,
        partial: PartialOutput,
    ) -> None:
        super().__init__(
            timeout=timeout,
            elapsed=elapsed,
            last_beat=partial.last_beat,
        )
        self.partial = partial


__all__ = [
    "PartialOutput",
    "RecoveredHang",
]
