"""Child-side subagent script.

Reads exactly one JSON-encoded task from stdin, runs a tiny handler,
writes one JSON-encoded result to stdout, then exits. The script is
self-contained so the dispatcher can launch it by file path; the
``sys.path`` shim below lets it import the package's heartbeat helpers
when it runs as a standalone script under the parent's interpreter.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subagent_dispatcher.heartbeat import HeartbeatEmitter  # noqa: E402


NOISY_LINE_BODY = "x" * 512


def _emit_noisy_progress(line_count: int) -> None:
    for index in range(line_count):
        sys.stdout.write(f"progress {index}: {NOISY_LINE_BODY}\n")


def _run_slow_task(beat_count: int, interval: float) -> dict:
    emitter = HeartbeatEmitter.from_env()
    for index in range(beat_count):
        if emitter is not None:
            emitter.emit("working", detail=f"step {index + 1}/{beat_count}")
        time.sleep(interval)
    if emitter is not None:
        emitter.emit("done", detail="finished")
        emitter.close()
    return {"status": "ok", "result": f"slept {beat_count} ticks"}


def _run_wedge_task(initial_beats: int, sleep_for: float) -> dict:
    """Emit a few warm-up beats, then sleep without beating any further.

    Used by the step-4 watchdog tests to stage a child that looks alive
    long enough to ship a known last-seen sequence, then goes silent so
    the watchdog has something concrete to fire against.
    """
    emitter = HeartbeatEmitter.from_env()
    for index in range(initial_beats):
        if emitter is not None:
            emitter.emit("working", detail=f"warmup {index + 1}/{initial_beats}")
        time.sleep(0.01)
    time.sleep(sleep_for)
    if emitter is not None:
        emitter.close()
    return {"status": "ok", "result": "wedge survived"}


def _run_chatty_wedge(
    initial_beats: int,
    sleep_for: float,
    stdout_lines: int,
) -> dict:
    """Flush a few stdout lines, emit warm-up beats, then wedge.

    Used by the step-5 recovery tests to prove the dispatcher captures
    flushed stdout AND beat tail before killing the child.
    """
    emitter = HeartbeatEmitter.from_env()
    for index in range(stdout_lines):
        sys.stdout.write(f"chatty {index}: ready\n")
        sys.stdout.flush()
    for index in range(initial_beats):
        if emitter is not None:
            emitter.emit("working", detail=f"warmup {index + 1}/{initial_beats}")
        time.sleep(0.01)
    time.sleep(sleep_for)
    if emitter is not None:
        emitter.close()
    return {"status": "ok", "result": "chatty wedge survived"}


def handle(task: dict) -> dict:
    kind = task.get("kind")
    payload = task.get("payload", "")
    if kind == "echo":
        return {"status": "ok", "result": payload}
    if kind == "upper":
        return {"status": "ok", "result": str(payload).upper()}
    if kind == "reverse":
        return {"status": "ok", "result": str(payload)[::-1]}
    if kind == "noisy":
        _emit_noisy_progress(int(payload) if payload else 200)
        return {"status": "ok", "result": "done"}
    if kind == "slow":
        return _run_slow_task(
            beat_count=int(task.get("beat_count", 5)),
            interval=float(task.get("interval", 0.02)),
        )
    if kind == "wedge":
        return _run_wedge_task(
            initial_beats=int(task.get("initial_beats", 0)),
            sleep_for=float(task.get("sleep_for", 5.0)),
        )
    if kind == "chatty_wedge":
        return _run_chatty_wedge(
            initial_beats=int(task.get("initial_beats", 0)),
            sleep_for=float(task.get("sleep_for", 5.0)),
            stdout_lines=int(task.get("stdout_lines", 0)),
        )
    return {"status": "error", "error": f"unknown kind: {kind!r}"}


def main() -> int:
    raw = sys.stdin.readline()
    if not raw:
        sys.stdout.write(
            json.dumps({"status": "error", "error": "empty input"}) + "\n"
        )
        sys.stdout.flush()
        return 1
    task = json.loads(raw)
    response = handle(task)
    sys.stdout.write(json.dumps(response) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
