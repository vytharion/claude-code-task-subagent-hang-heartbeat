"""Structured telemetry for hang events.

Step 5 froze the postmortem of a watchdog-killed round trip into
``PartialOutput`` and carried it on ``RecoveredHang``. Step 6 finishes
the telemetry contract by enriching every ``HangEvent`` with three
derived fields that operators reach for first when triaging a hang:
``child_state`` (killed / exited-clean / exited-error / running),
``last_beat_age`` (seconds between the last heartbeat and the moment
the event was minted), and ``supervisor_action`` (the action the
parent took — currently always ``"kill"`` because that's the only
recovery the watchdog drives, but the field is reserved for future
``"warn"`` / ``"restart"`` paths). Together they make one telemetry
line self-contained: an operator reading a ``hang_recovered`` event in
the logs can tell what fired the watchdog without cross-referencing
other streams.
"""
from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

from subagent_dispatcher.heartbeat import Heartbeat
from subagent_dispatcher.recovery import RecoveredHang

TELEMETRY_LOGGER = "subagent_dispatcher.telemetry"
EVENT_HANG_RECOVERED = "hang_recovered"

CHILD_STATE_KILLED = "killed"
CHILD_STATE_EXITED_CLEAN = "exited_clean"
CHILD_STATE_EXITED_ERROR = "exited_error"
CHILD_STATE_RUNNING = "running"

SUPERVISOR_ACTION_KILL = "kill"


def _derive_child_state(killed: bool, returncode: Optional[int]) -> str:
    if killed:
        return CHILD_STATE_KILLED
    if returncode is None:
        return CHILD_STATE_RUNNING
    if returncode == 0:
        return CHILD_STATE_EXITED_CLEAN
    return CHILD_STATE_EXITED_ERROR


def _derive_last_beat_age(
    last_beat: Optional[Heartbeat],
    event_timestamp: float,
) -> Optional[float]:
    if last_beat is None:
        return None
    return max(0.0, event_timestamp - last_beat.timestamp)


def _beat_to_dict(beat: Heartbeat) -> Dict[str, Any]:
    return asdict(beat)


@dataclass(frozen=True)
class HangEvent:
    """JSON-serializable record describing one fired round trip."""

    event: str
    timestamp: float
    task: Dict[str, Any]
    timeout: float
    elapsed: float
    killed: bool
    returncode: Optional[int]
    last_beat: Optional[Heartbeat]
    last_beat_age: Optional[float]
    child_state: str
    supervisor_action: str
    beats: Tuple[Heartbeat, ...]
    stdout: str
    stderr: str

    @classmethod
    def from_recovered(
        cls,
        task: Dict[str, Any],
        err: RecoveredHang,
        timestamp: Optional[float] = None,
        supervisor_action: str = SUPERVISOR_ACTION_KILL,
    ) -> "HangEvent":
        partial = err.partial
        event_ts = time.time() if timestamp is None else timestamp
        return cls(
            event=EVENT_HANG_RECOVERED,
            timestamp=event_ts,
            task=dict(task),
            timeout=err.timeout,
            elapsed=partial.elapsed,
            killed=partial.killed,
            returncode=partial.returncode,
            last_beat=partial.last_beat,
            last_beat_age=_derive_last_beat_age(partial.last_beat, event_ts),
            child_state=_derive_child_state(partial.killed, partial.returncode),
            supervisor_action=supervisor_action,
            beats=partial.beats,
            stdout=partial.stdout,
            stderr=partial.stderr,
        )

    def beat_count(self) -> int:
        return len(self.beats)

    def stdout_bytes(self) -> int:
        return len(self.stdout.encode("utf-8"))

    def beat_sequences(self) -> List[int]:
        return [beat.sequence for beat in self.beats]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event": self.event,
            "timestamp": self.timestamp,
            "task": self.task,
            "timeout": self.timeout,
            "elapsed": self.elapsed,
            "killed": self.killed,
            "returncode": self.returncode,
            "last_beat": _last_beat_dict(self.last_beat),
            "last_beat_age": self.last_beat_age,
            "child_state": self.child_state,
            "supervisor_action": self.supervisor_action,
            "beat_count": self.beat_count(),
            "beats": [_beat_to_dict(beat) for beat in self.beats],
            "stdout": self.stdout,
            "stderr": self.stderr,
            "stdout_bytes": self.stdout_bytes(),
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)


def _last_beat_dict(beat: Optional[Heartbeat]) -> Optional[Dict[str, Any]]:
    if beat is None:
        return None
    return _beat_to_dict(beat)


class TelemetryEmitter:
    """Ships ``HangEvent`` records as JSON lines to a caller-supplied sink."""

    def __init__(
        self,
        sink: Optional[Callable[[str], None]] = None,
    ) -> None:
        self._sink = sink if sink is not None else _default_sink

    def emit(self, event: HangEvent) -> str:
        line = event.to_json()
        self._sink(line)
        return line


def _default_sink(line: str) -> None:
    logging.getLogger(TELEMETRY_LOGGER).error(line)


__all__ = [
    "CHILD_STATE_EXITED_CLEAN",
    "CHILD_STATE_EXITED_ERROR",
    "CHILD_STATE_KILLED",
    "CHILD_STATE_RUNNING",
    "EVENT_HANG_RECOVERED",
    "HangEvent",
    "SUPERVISOR_ACTION_KILL",
    "TELEMETRY_LOGGER",
    "TelemetryEmitter",
]
