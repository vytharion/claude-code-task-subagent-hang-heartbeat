"""Parent-side heartbeat watchdog.

The watchdog turns the passive heartbeat stream from step 3 into an
enforceable liveness contract. It runs a daemon thread that polls a
monotonic deadline; every beat pushes the deadline forward by
``timeout`` seconds, and the first poll that finds the deadline in the
past fires an ``on_timeout`` callback and freezes the watchdog in a
``fired`` state. Step 4 wires that callback to ``proc.kill()`` so a
silent child no longer waits out the parent's wall clock.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

from subagent_dispatcher.heartbeat import Heartbeat


class HeartbeatTimeout(RuntimeError):
    """Raised when the gap between heartbeats exceeds the configured budget."""

    def __init__(
        self,
        timeout: float,
        elapsed: float,
        last_beat: Optional[Heartbeat],
    ) -> None:
        self.timeout = timeout
        self.elapsed = elapsed
        self.last_beat = last_beat
        sequence = last_beat.sequence if last_beat is not None else None
        super().__init__(
            f"no heartbeat for {elapsed:.3f}s "
            f"(budget {timeout:.3f}s, last seq={sequence})"
        )


@dataclass(frozen=True)
class WatchdogState:
    last_beat: Optional[Heartbeat]
    elapsed: float
    fired: bool


class HeartbeatWatchdog:
    """Polls a monotonic deadline and fires when no beat arrives in time."""

    def __init__(
        self,
        timeout: float,
        poll_interval: Optional[float] = None,
        on_timeout: Optional[Callable[["HeartbeatWatchdog"], None]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if timeout <= 0:
            raise ValueError("watchdog timeout must be > 0")
        self._timeout = timeout
        self._poll_interval = _resolve_poll_interval(poll_interval, timeout)
        self._on_timeout = on_timeout
        self._clock = clock
        self._lock = threading.Lock()
        self._last_beat: Optional[Heartbeat] = None
        self._last_seen_at: float = self._clock()
        self._fired = False
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    @property
    def timeout(self) -> float:
        return self._timeout

    def start(self) -> None:
        with self._lock:
            self._last_seen_at = self._clock()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self, join_timeout: Optional[float] = 1.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=join_timeout)

    def notice_beat(self, beat: Heartbeat) -> None:
        with self._lock:
            if self._fired:
                return
            self._last_beat = beat
            self._last_seen_at = self._clock()

    def snapshot(self) -> WatchdogState:
        with self._lock:
            return WatchdogState(
                last_beat=self._last_beat,
                elapsed=self._clock() - self._last_seen_at,
                fired=self._fired,
            )

    def fired(self) -> bool:
        with self._lock:
            return self._fired

    def raise_if_fired(self) -> None:
        state = self.snapshot()
        if not state.fired:
            return
        raise HeartbeatTimeout(
            timeout=self._timeout,
            elapsed=state.elapsed,
            last_beat=state.last_beat,
        )

    def _loop(self) -> None:
        while not self._stop.wait(self._poll_interval):
            if self._check_deadline():
                return

    def _check_deadline(self) -> bool:
        with self._lock:
            if self._fired:
                return True
            elapsed = self._clock() - self._last_seen_at
            if elapsed < self._timeout:
                return False
            self._fired = True
        self._fire_callback()
        return True

    def _fire_callback(self) -> None:
        if self._on_timeout is None:
            return
        self._on_timeout(self)


def _resolve_poll_interval(
    poll_interval: Optional[float],
    timeout: float,
) -> float:
    if poll_interval is not None:
        return poll_interval
    return min(0.05, timeout / 4.0)
