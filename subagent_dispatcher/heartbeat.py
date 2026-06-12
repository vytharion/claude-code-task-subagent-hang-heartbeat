"""Heartbeat protocol over an inherited side-channel pipe.

The parent opens a fresh ``os.pipe`` and hands the write end to the
child through ``subprocess.Popen(pass_fds=...)``. The child discovers
the fd number from the ``HEARTBEAT_FD`` environment variable, wraps
it in a line-buffered text stream, and writes one JSON envelope per
liveness beat. The parent drains the read end on a dedicated thread
so a busy stdout pipe cannot starve a heartbeat — and a stalled
heartbeat reader cannot starve stdout either.
"""
from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import asdict, dataclass
from typing import Callable, List, Optional, TextIO

HEARTBEAT_FD_ENV = "SUBAGENT_HEARTBEAT_FD"


@dataclass(frozen=True)
class Heartbeat:
    sequence: int
    timestamp: float
    status: str
    detail: Optional[str] = None


def heartbeat_to_json(beat: Heartbeat) -> str:
    return json.dumps(asdict(beat))


def heartbeat_from_json(line: str) -> Heartbeat:
    raw = json.loads(line)
    return Heartbeat(
        sequence=int(raw["sequence"]),
        timestamp=float(raw["timestamp"]),
        status=str(raw["status"]),
        detail=raw.get("detail"),
    )


class HeartbeatEmitter:
    """Child-side writer that fires JSON heartbeats over an inherited fd."""

    def __init__(self, channel: TextIO):
        self._channel = channel
        self._sequence = 0
        self._lock = threading.Lock()
        self._closed = False

    @classmethod
    def from_env(
        cls,
        env_var: str = HEARTBEAT_FD_ENV,
    ) -> Optional["HeartbeatEmitter"]:
        raw = os.environ.get(env_var)
        if not raw:
            return None
        fd = int(raw)
        channel = os.fdopen(fd, "w", buffering=1, encoding="utf-8")
        return cls(channel)

    def emit(
        self,
        status: str = "alive",
        detail: Optional[str] = None,
    ) -> Heartbeat:
        with self._lock:
            self._sequence += 1
            beat = Heartbeat(
                sequence=self._sequence,
                timestamp=time.time(),
                status=status,
                detail=detail,
            )
            self._channel.write(heartbeat_to_json(beat) + "\n")
            self._channel.flush()
            return beat

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._channel.close()


class HeartbeatChannel:
    """Parent-side reader that consumes heartbeats on a background thread."""

    def __init__(self) -> None:
        read_fd, write_fd = os.pipe()
        self._read_fd = read_fd
        self.write_fd = write_fd
        self._reader: Optional[TextIO] = None
        self._thread: Optional[threading.Thread] = None
        self._beats: List[Heartbeat] = []
        self._lock = threading.Lock()
        self._on_beat: Optional[Callable[[Heartbeat], None]] = None
        self._write_fd_closed = False

    def env_value(self) -> str:
        return str(self.write_fd)

    def start_reader(
        self,
        on_beat: Optional[Callable[[Heartbeat], None]] = None,
    ) -> None:
        # The child inherits the write end; the parent's copy must be
        # closed so the reader sees EOF when the child exits.
        self._close_parent_write_end()
        self._on_beat = on_beat
        self._reader = os.fdopen(self._read_fd, "r", encoding="utf-8")
        self._thread = threading.Thread(target=self._drain, daemon=True)
        self._thread.start()

    def _close_parent_write_end(self) -> None:
        if self._write_fd_closed:
            return
        self._write_fd_closed = True
        os.close(self.write_fd)

    def _drain(self) -> None:
        assert self._reader is not None
        for line in self._reader:
            stripped = line.strip()
            if not stripped:
                continue
            self._record(heartbeat_from_json(stripped))

    def _record(self, beat: Heartbeat) -> None:
        with self._lock:
            self._beats.append(beat)
        if self._on_beat is not None:
            self._on_beat(beat)

    def join(self, timeout: Optional[float] = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    def close(self) -> None:
        self._close_parent_write_end()
        if self._reader is not None:
            self._reader.close()
            self._reader = None

    def beats(self) -> List[Heartbeat]:
        with self._lock:
            return list(self._beats)
