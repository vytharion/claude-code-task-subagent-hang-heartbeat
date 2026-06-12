"""Watchdog tests.

Unit tests pin down the deadline math (no beat → fire after ``timeout``
seconds; beats arriving in time → silent; ``notice_beat`` resets the
clock) using an injected ``FakeClock`` so the suite stays fast and
deterministic. Integration tests run a real subprocess and prove the
dispatcher fires the watchdog, kills the child, and surfaces
``HeartbeatTimeout`` with the last-seen beat preserved.
"""
from __future__ import annotations

import threading
import time

import pytest

from subagent_dispatcher import (
    Heartbeat,
    HeartbeatTimeout,
    HeartbeatWatchdog,
    dispatch_with_watchdog,
)


class FakeClock:
    """Monotonic clock stand-in that only advances on explicit calls."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = start
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self._now

    def advance(self, by: float) -> None:
        with self._lock:
            self._now += by


def _beat(sequence: int, status: str = "alive") -> Heartbeat:
    return Heartbeat(sequence=sequence, timestamp=0.0, status=status)


def _wait_until_fired(watchdog: HeartbeatWatchdog, budget: float) -> bool:
    deadline = time.monotonic() + budget
    while time.monotonic() < deadline:
        if watchdog.fired():
            return True
        time.sleep(0.005)
    return watchdog.fired()


def test_watchdog_rejects_non_positive_timeout():
    with pytest.raises(ValueError):
        HeartbeatWatchdog(timeout=0.0)
    with pytest.raises(ValueError):
        HeartbeatWatchdog(timeout=-1.0)


def test_watchdog_fires_when_no_beat_arrives_in_time():
    fired = threading.Event()
    watchdog = HeartbeatWatchdog(
        timeout=0.05,
        poll_interval=0.01,
        on_timeout=lambda _wd: fired.set(),
    )
    watchdog.start()
    try:
        assert fired.wait(timeout=1.0)
        assert watchdog.fired() is True
    finally:
        watchdog.stop()


def test_watchdog_does_not_fire_when_beats_arrive_in_time():
    watchdog = HeartbeatWatchdog(timeout=0.3, poll_interval=0.01)
    watchdog.start()
    try:
        deadline = time.monotonic() + 0.25
        sequence = 0
        while time.monotonic() < deadline:
            sequence += 1
            watchdog.notice_beat(_beat(sequence))
            time.sleep(0.03)
        assert watchdog.fired() is False
    finally:
        watchdog.stop()


def test_notice_beat_resets_deadline_with_fake_clock():
    clock = FakeClock(start=100.0)
    fired = threading.Event()
    watchdog = HeartbeatWatchdog(
        timeout=1.0,
        poll_interval=0.005,
        on_timeout=lambda _wd: fired.set(),
        clock=clock,
    )
    watchdog.start()
    try:
        for index in range(5):
            time.sleep(0.02)
            clock.advance(0.5)
            watchdog.notice_beat(_beat(index + 1))
        # 5 * 0.5 = 2.5s of fake time elapsed, but every gap stayed at
        # 0.5s thanks to notice_beat. Watchdog must still be quiet.
        assert watchdog.fired() is False
        time.sleep(0.02)
        clock.advance(2.0)
        assert fired.wait(timeout=1.0)
        state = watchdog.snapshot()
        assert state.last_beat is not None
        assert state.last_beat.sequence == 5
    finally:
        watchdog.stop()


def test_raise_if_fired_carries_last_beat_and_elapsed():
    clock = FakeClock(start=0.0)
    watchdog = HeartbeatWatchdog(
        timeout=0.1,
        poll_interval=0.005,
        clock=clock,
    )
    last = Heartbeat(sequence=11, timestamp=42.0, status="working")
    watchdog.notice_beat(last)
    watchdog.start()
    try:
        time.sleep(0.02)
        clock.advance(5.0)
        assert _wait_until_fired(watchdog, budget=1.0)
    finally:
        watchdog.stop()
    with pytest.raises(HeartbeatTimeout) as excinfo:
        watchdog.raise_if_fired()
    err = excinfo.value
    assert err.last_beat == last
    assert err.elapsed >= 0.1
    assert err.timeout == pytest.approx(0.1)
    assert "seq=11" in str(err)


def test_raise_if_fired_is_a_noop_when_not_fired():
    watchdog = HeartbeatWatchdog(timeout=10.0, poll_interval=0.01)
    watchdog.start()
    try:
        watchdog.notice_beat(_beat(1))
        watchdog.raise_if_fired()
    finally:
        watchdog.stop()


def test_notice_beat_after_fire_does_not_revive_watchdog():
    clock = FakeClock(start=0.0)
    watchdog = HeartbeatWatchdog(
        timeout=0.05,
        poll_interval=0.005,
        clock=clock,
    )
    watchdog.start()
    try:
        clock.advance(1.0)
        assert _wait_until_fired(watchdog, budget=1.0)
        watchdog.notice_beat(_beat(99))
        assert watchdog.fired() is True
    finally:
        watchdog.stop()


def test_on_timeout_callback_fires_exactly_once():
    calls = []
    calls_lock = threading.Lock()

    def on_timeout(_wd: HeartbeatWatchdog) -> None:
        with calls_lock:
            calls.append(time.monotonic())

    watchdog = HeartbeatWatchdog(
        timeout=0.02,
        poll_interval=0.005,
        on_timeout=on_timeout,
    )
    watchdog.start()
    try:
        assert _wait_until_fired(watchdog, budget=1.0)
        time.sleep(0.1)
    finally:
        watchdog.stop()
    with calls_lock:
        assert len(calls) == 1


def test_dispatch_with_watchdog_runs_fast_task_without_firing():
    response, beats = dispatch_with_watchdog(
        {"kind": "slow", "beat_count": 4, "interval": 0.02},
        heartbeat_timeout=1.0,
        overall_timeout=5.0,
    )
    assert response == {"status": "ok", "result": "slept 4 ticks"}
    assert [beat.status for beat in beats] == ["working"] * 4 + ["done"]


def test_dispatch_with_watchdog_fires_when_child_wedges_after_warmup():
    with pytest.raises(HeartbeatTimeout) as excinfo:
        dispatch_with_watchdog(
            {"kind": "wedge", "initial_beats": 2, "sleep_for": 5.0},
            heartbeat_timeout=0.3,
            overall_timeout=10.0,
        )
    err = excinfo.value
    assert err.last_beat is not None
    assert err.last_beat.sequence == 2
    assert err.elapsed >= 0.3


def test_dispatch_with_watchdog_fires_when_child_never_beats():
    with pytest.raises(HeartbeatTimeout) as excinfo:
        dispatch_with_watchdog(
            {"kind": "wedge", "initial_beats": 0, "sleep_for": 5.0},
            heartbeat_timeout=0.2,
            overall_timeout=10.0,
        )
    err = excinfo.value
    assert err.last_beat is None
    assert err.elapsed >= 0.2


def test_dispatch_with_watchdog_callback_receives_every_beat():
    captured: list[int] = []
    captured_lock = threading.Lock()

    def on_beat(beat: Heartbeat) -> None:
        with captured_lock:
            captured.append(beat.sequence)

    response, beats = dispatch_with_watchdog(
        {"kind": "slow", "beat_count": 3, "interval": 0.01},
        heartbeat_timeout=1.0,
        on_heartbeat=on_beat,
        overall_timeout=5.0,
    )
    assert response["status"] == "ok"
    with captured_lock:
        assert captured == [1, 2, 3, 4]
    assert len(beats) == 4
