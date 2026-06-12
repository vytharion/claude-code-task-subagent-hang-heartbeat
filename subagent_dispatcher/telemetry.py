"""Structured telemetry for hang events.

Step 5 froze the postmortem of a watchdog-killed round trip into
``PartialOutput`` and carried it on ``RecoveredHang``. That gives the
caller everything they need in-memory, but the operator usually wants
the failure on disk in a form they can ``jq`` through — not just an
exception. ``HangEvent`` reshapes the postmortem into a
JSON-serializable record (task input, beat timeline, captured streams,
exit metadata, elapsed) and ``TelemetryEmitter`` ships exactly one JSON
line per fired round trip to a caller-supplied sink. The default sink
is the stdlib ``logging`` module so wiring telemetry costs zero new
dependencies.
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
    beats: Tuple[Heartbeat, ...]
    stdout: str
    stderr: str

    @classmethod
    def from_recovered(
        cls,
        task: Dict[str, Any],
        err: RecoveredHang,
        timestamp: Optional[float] = None,
    ) -> "HangEvent":
        partial = err.partial
        return cls(
            event=EVENT_HANG_RECOVERED,
            timestamp=time.time() if timestamp is None else timestamp,
            task=dict(task),
            timeout=err.timeout,
            elapsed=partial.elapsed,
            killed=partial.killed,
            returncode=partial.returncode,
            last_beat=partial.last_beat,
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
    "EVENT_HANG_RECOVERED",
    "HangEvent",
    "TELEMETRY_LOGGER",
    "TelemetryEmitter",
]
