"""Telemetry tests.

Unit tests pin down the JSON shape of ``HangEvent`` — every field that
``RecoveredHang`` carries (task, timeout, elapsed, last beat, beat
tail, captured streams, exit metadata) lands in the serialized record,
and a child that never beat reports a null ``last_beat`` instead of
crashing. Integration tests run a real subprocess through
``dispatch_with_telemetry`` and assert (1) the happy path emits nothing,
(2) a wedged child causes a single JSON line whose ``stdout`` matches
the flushed lines and whose ``last_beat.sequence`` matches the last
warm-up beat, (3) the dispatcher still re-raises ``RecoveredHang`` so
callers' exception contracts are intact.
"""
from __future__ import annotations

import json
import logging
from typing import List

import pytest

from subagent_dispatcher import (
    EVENT_HANG_RECOVERED,
    TELEMETRY_LOGGER,
    HangEvent,
    Heartbeat,
    HeartbeatTimeout,
    PartialOutput,
    RecoveredHang,
    TelemetryEmitter,
    dispatch_with_telemetry,
)


def _beat(sequence: int, status: str = "working") -> Heartbeat:
    return Heartbeat(sequence=sequence, timestamp=1234.5, status=status)


def _make_recovered(
    initial_beats: int = 2,
    stdout: str = "",
    stderr: str = "",
    elapsed: float = 0.42,
    timeout: float = 0.3,
) -> RecoveredHang:
    beats = tuple(_beat(i + 1) for i in range(initial_beats))
    last = beats[-1] if beats else None
    partial = PartialOutput(
        stdout=stdout,
        stderr=stderr,
        beats=beats,
        last_beat=last,
        returncode=-9,
        killed=True,
        elapsed=elapsed,
    )
    return RecoveredHang(timeout=timeout, elapsed=elapsed, partial=partial)


def test_hang_event_from_recovered_serializes_full_postmortem():
    err = _make_recovered(initial_beats=2, stdout="chatty 0: ready\n")
    event = HangEvent.from_recovered(
        {"kind": "wedge", "initial_beats": 2},
        err,
        timestamp=100.0,
    )
    decoded = json.loads(event.to_json())
    assert decoded["event"] == EVENT_HANG_RECOVERED
    assert decoded["timestamp"] == 100.0
    assert decoded["task"] == {"kind": "wedge", "initial_beats": 2}
    assert decoded["timeout"] == pytest.approx(0.3)
    assert decoded["elapsed"] == pytest.approx(0.42)
    assert decoded["killed"] is True
    assert decoded["returncode"] == -9
    assert decoded["last_beat"]["sequence"] == 2
    assert decoded["last_beat"]["status"] == "working"
    assert decoded["beat_count"] == 2
    assert [b["sequence"] for b in decoded["beats"]] == [1, 2]
    assert decoded["stdout"] == "chatty 0: ready\n"
    assert decoded["stdout_bytes"] == len(decoded["stdout"].encode("utf-8"))


def test_hang_event_serializes_null_last_beat_when_child_silent():
    err = _make_recovered(initial_beats=0)
    event = HangEvent.from_recovered({"kind": "wedge"}, err, timestamp=1.0)
    decoded = json.loads(event.to_json())
    assert decoded["last_beat"] is None
    assert decoded["beat_count"] == 0
    assert decoded["beats"] == []
    assert decoded["stdout"] == ""


def test_hang_event_does_not_mutate_caller_task():
    task = {"kind": "wedge"}
    err = _make_recovered(initial_beats=1)
    event = HangEvent.from_recovered(task, err, timestamp=1.0)
    event.task["kind"] = "tampered"
    assert task["kind"] == "wedge"


def test_hang_event_timestamp_defaults_to_wall_clock():
    err = _make_recovered(initial_beats=1)
    event = HangEvent.from_recovered({"kind": "wedge"}, err)
    assert event.timestamp > 0.0


def test_hang_event_beat_sequences_helper_returns_ordered_ints():
    err = _make_recovered(initial_beats=3)
    event = HangEvent.from_recovered({"kind": "wedge"}, err, timestamp=1.0)
    assert event.beat_sequences() == [1, 2, 3]


def test_telemetry_emitter_routes_to_supplied_sink():
    captured: List[str] = []
    emitter = TelemetryEmitter(sink=captured.append)
    err = _make_recovered(initial_beats=1)
    line = emitter.emit(HangEvent.from_recovered({"kind": "wedge"}, err))
    assert captured == [line]
    decoded = json.loads(line)
    assert decoded["event"] == EVENT_HANG_RECOVERED


def test_telemetry_emitter_default_sink_routes_to_stdlib_logger(caplog):
    emitter = TelemetryEmitter()
    err = _make_recovered(initial_beats=1)
    with caplog.at_level(logging.ERROR, logger=TELEMETRY_LOGGER):
        emitter.emit(HangEvent.from_recovered({"kind": "wedge"}, err))
    matching = [r for r in caplog.records if r.name == TELEMETRY_LOGGER]
    assert len(matching) == 1
    decoded = json.loads(matching[0].getMessage())
    assert decoded["event"] == EVENT_HANG_RECOVERED


def test_dispatch_with_telemetry_happy_path_emits_nothing():
    captured: List[str] = []
    emitter = TelemetryEmitter(sink=captured.append)
    response, beats = dispatch_with_telemetry(
        {"kind": "slow", "beat_count": 2, "interval": 0.01},
        heartbeat_timeout=1.0,
        overall_timeout=5.0,
        emitter=emitter,
    )
    assert response == {"status": "ok", "result": "slept 2 ticks"}
    assert [beat.status for beat in beats] == ["working", "working", "done"]
    assert captured == []


def test_dispatch_with_telemetry_logs_event_on_wedge_then_reraises():
    captured: List[str] = []
    emitter = TelemetryEmitter(sink=captured.append)
    with pytest.raises(RecoveredHang) as excinfo:
        dispatch_with_telemetry(
            {
                "kind": "chatty_wedge",
                "initial_beats": 2,
                "sleep_for": 5.0,
                "stdout_lines": 2,
            },
            heartbeat_timeout=0.3,
            overall_timeout=10.0,
            emitter=emitter,
        )
    assert isinstance(excinfo.value, HeartbeatTimeout)
    assert len(captured) == 1
    decoded = json.loads(captured[0])
    assert decoded["event"] == EVENT_HANG_RECOVERED
    assert decoded["task"]["kind"] == "chatty_wedge"
    assert decoded["killed"] is True
    assert decoded["returncode"] != 0
    assert decoded["last_beat"]["sequence"] == 2
    assert decoded["beat_count"] == 2
    assert "chatty 0: ready" in decoded["stdout"]
    assert "chatty 1: ready" in decoded["stdout"]
    assert decoded["elapsed"] >= 0.3
    assert decoded["timeout"] == pytest.approx(0.3)


def test_dispatch_with_telemetry_logs_event_for_silent_child():
    captured: List[str] = []
    emitter = TelemetryEmitter(sink=captured.append)
    with pytest.raises(RecoveredHang):
        dispatch_with_telemetry(
            {"kind": "wedge", "initial_beats": 0, "sleep_for": 5.0},
            heartbeat_timeout=0.2,
            overall_timeout=10.0,
            emitter=emitter,
        )
    assert len(captured) == 1
    decoded = json.loads(captured[0])
    assert decoded["last_beat"] is None
    assert decoded["beat_count"] == 0
    assert decoded["stdout"] == ""
    assert decoded["killed"] is True


def test_dispatch_with_telemetry_default_emitter_logs_to_stdlib_logger(caplog):
    with caplog.at_level(logging.ERROR, logger=TELEMETRY_LOGGER):
        with pytest.raises(RecoveredHang):
            dispatch_with_telemetry(
                {"kind": "wedge", "initial_beats": 1, "sleep_for": 5.0},
                heartbeat_timeout=0.2,
                overall_timeout=10.0,
            )
    matching = [r for r in caplog.records if r.name == TELEMETRY_LOGGER]
    assert len(matching) == 1
    decoded = json.loads(matching[0].getMessage())
    assert decoded["event"] == EVENT_HANG_RECOVERED
    assert decoded["task"]["kind"] == "wedge"
    assert decoded["last_beat"]["sequence"] == 1
