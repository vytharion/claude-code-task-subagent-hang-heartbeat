"""Child-side subagent script.

Reads exactly one JSON-encoded task from stdin, runs a tiny handler,
writes one JSON-encoded result to stdout, then exits. The script is
self-contained so the dispatcher can launch it by file path without
needing the parent package on `sys.path`.
"""
from __future__ import annotations

import json
import sys


NOISY_LINE_BODY = "x" * 512


def _emit_noisy_progress(line_count: int) -> None:
    for index in range(line_count):
        sys.stdout.write(f"progress {index}: {NOISY_LINE_BODY}\n")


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
