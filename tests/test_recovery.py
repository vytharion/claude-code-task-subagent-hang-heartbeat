"""Recovery tests.

Unit tests pin down the ``PartialOutput`` dataclass helpers and the
``RecoveredHang`` exception shape — that it still passes ``isinstance``
checks for ``HeartbeatTimeout`` so step-4 callers keep working, and
that it carries the partial state the dispatcher captured. Integration
tests run a real subprocess that flushes stdout AND beats before
wedging, then assert ``dispatch_with_recovery`` captures both before
killing the child.
"""
from __future__ import annotations

import threading

import pytest

from subagent_dispatcher import (
    Heartbeat,
    HeartbeatTimeout,
    PartialOutput,
    RecoveredHang,
    dispatch_with_recovery,
)


def _beat(sequence: int, status: str = "working") -> Heartbeat:
    return Heartbeat(sequence=sequence, timestamp=0.0, status=status)


def test_partial_output_helpers_count_lines_and_beats():
    last = _beat(3, status="working")
    partial = PartialOutput(
        stdout="chatty 0: ready\nchatty 1: ready\n\n",
        stderr="warning: late beat\n",
        beats=(_beat(1), _beat(2), last),
        last_beat=last,
        returncode=-9,
        killed=True,
        elapsed=0.42,
    )
    assert partial.stdout_lines() == ["chatty 0: ready", "chatty 1: ready"]
    assert partial.stderr_lines() == ["warning: late beat"]
    assert partial.beat_count() == 3
    assert partial.last_status() == "working"
    assert partial.stdout_bytes() == len(partial.stdout.encode("utf-8"))


def test_partial_output_when_child_was_silent():
    partial = PartialOutput(
        stdout="",
        stderr="",
        beats=(),
        last_beat=None,
        returncode=None,
        killed=True,
        elapsed=0.1,
    )
    assert partial.stdout_lines() == []
    assert partial.stderr_lines() == []
    assert partial.beat_count() == 0
    assert partial.last_status() is None
    assert partial.stdout_bytes() == 0


def test_recovered_hang_is_heartbeat_timeout_subclass():
    last = _beat(7)
    partial = PartialOutput(
        stdout="x",
        stderr="",
        beats=(last,),
        last_beat=last,
        returncode=-9,
        killed=True,
        elapsed=0.5,
    )
    err = RecoveredHang(timeout=0.3, elapsed=0.5, partial=partial)
    assert isinstance(err, HeartbeatTimeout)
    assert err.partial is partial
    assert err.last_beat == last
    assert err.timeout == pytest.approx(0.3)
    assert err.elapsed == pytest.approx(0.5)
    assert "seq=7" in str(err)


def test_dispatch_with_recovery_runs_fast_task_without_firing():
    response, beats = dispatch_with_recovery(
        {"kind": "slow", "beat_count": 3, "interval": 0.01},
        heartbeat_timeout=1.0,
        overall_timeout=5.0,
    )
    assert response == {"status": "ok", "result": "slept 3 ticks"}
    assert [beat.status for beat in beats] == ["working"] * 3 + ["done"]


def test_dispatch_with_recovery_captures_flushed_stdout_on_wedge():
    with pytest.raises(RecoveredHang) as excinfo:
        dispatch_with_recovery(
            {
                "kind": "chatty_wedge",
                "initial_beats": 2,
                "sleep_for": 5.0,
                "stdout_lines": 3,
            },
            heartbeat_timeout=0.3,
            overall_timeout=10.0,
        )
    err = excinfo.value
    assert isinstance(err, HeartbeatTimeout)
    assert err.partial.killed is True
    assert err.partial.returncode is not None
    assert err.partial.returncode != 0
    assert err.partial.stdout_lines() == [
        "chatty 0: ready",
        "chatty 1: ready",
        "chatty 2: ready",
    ]
    assert err.partial.beat_count() == 2
    assert err.partial.last_beat is not None
    assert err.partial.last_beat.sequence == 2
    assert err.partial.elapsed >= 0.3


def test_dispatch_with_recovery_captures_empty_partial_when_child_silent():
    with pytest.raises(RecoveredHang) as excinfo:
        dispatch_with_recovery(
            {"kind": "wedge", "initial_beats": 0, "sleep_for": 5.0},
            heartbeat_timeout=0.2,
            overall_timeout=10.0,
        )
    err = excinfo.value
    assert err.partial.stdout == ""
    assert err.partial.beat_count() == 0
    assert err.partial.last_beat is None
    assert err.partial.last_status() is None
    assert err.partial.killed is True
    assert err.partial.returncode != 0


def test_dispatch_with_recovery_callback_receives_partial_beats():
    captured: list[int] = []
    captured_lock = threading.Lock()

    def on_beat(beat: Heartbeat) -> None:
        with captured_lock:
            captured.append(beat.sequence)

    with pytest.raises(RecoveredHang) as excinfo:
        dispatch_with_recovery(
            {
                "kind": "chatty_wedge",
                "initial_beats": 2,
                "sleep_for": 5.0,
                "stdout_lines": 0,
            },
            heartbeat_timeout=0.3,
            on_heartbeat=on_beat,
            overall_timeout=10.0,
        )
    with captured_lock:
        assert captured == [1, 2]
    assert excinfo.value.partial.beat_count() == 2


def test_dispatch_with_recovery_step4_callers_can_catch_heartbeat_timeout():
    with pytest.raises(HeartbeatTimeout) as excinfo:
        dispatch_with_recovery(
            {"kind": "wedge", "initial_beats": 1, "sleep_for": 5.0},
            heartbeat_timeout=0.2,
            overall_timeout=10.0,
        )
    err = excinfo.value
    assert isinstance(err, RecoveredHang)
    assert err.last_beat is not None
    assert err.last_beat.sequence == 1
    assert err.elapsed >= 0.2
