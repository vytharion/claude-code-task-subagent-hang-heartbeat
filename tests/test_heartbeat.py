"""Heartbeat protocol tests.

Covers the JSON envelope round-trip, the emitter's monotonic sequence,
and the parent-side dispatcher proving that beats flow over the side
channel before the stdout response arrives.
"""
from __future__ import annotations

import io
import json
import threading
import time
from pathlib import Path

import pytest

from subagent_dispatcher import (
    Heartbeat,
    HeartbeatEmitter,
    dispatch,
    dispatch_with_heartbeat,
    heartbeat_from_json,
    heartbeat_to_json,
)


def test_heartbeat_envelope_round_trips_through_json():
    beat = Heartbeat(sequence=7, timestamp=1234.5, status="working", detail="x")
    restored = heartbeat_from_json(heartbeat_to_json(beat))
    assert restored == beat


def test_heartbeat_from_json_tolerates_missing_detail():
    payload = json.dumps(
        {"sequence": 1, "timestamp": 0.0, "status": "alive"}
    )
    beat = heartbeat_from_json(payload)
    assert beat.detail is None
    assert beat.status == "alive"


def test_emitter_sequence_is_monotonic_and_thread_safe():
    sink = io.StringIO()
    emitter = HeartbeatEmitter(sink)
    threads = [
        threading.Thread(target=lambda: emitter.emit("alive"))
        for _ in range(50)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    lines = [line for line in sink.getvalue().splitlines() if line]
    sequences = sorted(heartbeat_from_json(line).sequence for line in lines)
    assert sequences == list(range(1, 51))


def test_dispatch_with_heartbeat_receives_beats_during_slow_task():
    response, beats = dispatch_with_heartbeat(
        {"kind": "slow", "beat_count": 5, "interval": 0.02},
        timeout=10.0,
    )
    assert response == {"status": "ok", "result": "slept 5 ticks"}
    assert len(beats) == 6  # 5 working + 1 done
    statuses = [beat.status for beat in beats]
    assert statuses == ["working"] * 5 + ["done"]
    sequences = [beat.sequence for beat in beats]
    assert sequences == list(range(1, 7))


def test_dispatch_with_heartbeat_invokes_callback_per_beat():
    captured: list[Heartbeat] = []
    callback_lock = threading.Lock()

    def on_beat(beat: Heartbeat) -> None:
        with callback_lock:
            captured.append(beat)

    response, beats = dispatch_with_heartbeat(
        {"kind": "slow", "beat_count": 3, "interval": 0.01},
        timeout=10.0,
        on_heartbeat=on_beat,
    )
    assert response["status"] == "ok"
    assert len(captured) == len(beats) == 4
    assert [beat.sequence for beat in captured] == [1, 2, 3, 4]


def test_dispatch_with_heartbeat_returns_empty_beats_when_task_emits_none():
    response, beats = dispatch_with_heartbeat(
        {"kind": "echo", "payload": "quiet"},
        timeout=5.0,
    )
    assert response == {"status": "ok", "result": "quiet"}
    assert beats == []


def test_dispatch_with_heartbeat_beats_arrive_before_response_returns():
    """The reader thread must see beats while the task is still running."""
    timestamps_first_beat: list[float] = []
    start = time.monotonic()

    def on_beat(beat: Heartbeat) -> None:
        if not timestamps_first_beat:
            timestamps_first_beat.append(time.monotonic() - start)

    response, beats = dispatch_with_heartbeat(
        {"kind": "slow", "beat_count": 10, "interval": 0.05},
        timeout=10.0,
        on_heartbeat=on_beat,
    )
    elapsed_total = time.monotonic() - start
    assert response["status"] == "ok"
    assert len(beats) == 11  # 10 working + 1 done
    # First beat must arrive well before the slow task finishes.
    assert timestamps_first_beat[0] < elapsed_total / 2


def test_plain_dispatch_still_works_with_heartbeat_module_imported():
    """Importing heartbeat helpers must not regress the step-1 dispatcher."""
    response = dispatch({"kind": "echo", "payload": "still here"})
    assert response == {"status": "ok", "result": "still here"}


def test_subagent_handles_slow_task_without_emitter(tmp_path: Path):
    """A child run with no HEARTBEAT_FD env var still completes cleanly."""
    import os
    import subprocess
    import sys

    from subagent_dispatcher.dispatcher import DEFAULT_SUBAGENT_SCRIPT

    env = {key: value for key, value in os.environ.items()
           if key != "SUBAGENT_HEARTBEAT_FD"}
    request = json.dumps(
        {"kind": "slow", "beat_count": 2, "interval": 0.01}
    ) + "\n"
    completed = subprocess.run(
        [sys.executable, str(DEFAULT_SUBAGENT_SCRIPT)],
        input=request,
        capture_output=True,
        text=True,
        timeout=5,
        env=env,
        check=True,
    )
    last_line = completed.stdout.strip().splitlines()[-1]
    assert json.loads(last_line) == {
        "status": "ok",
        "result": "slept 2 ticks",
    }
