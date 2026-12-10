"""A trace of what each worker did, for measuring runs afterwards.

Each worker appends one line of JSON per event to its own file. Appending to
a local file costs microseconds and needs no network, so tracing does not
distort the timings it records, and it keeps working during a partition.
Lines already written survive the process being killed.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path


class Tracer:
    def __init__(self, directory, worker_id: str):
        self.worker_id = worker_id
        Path(directory).mkdir(parents=True, exist_ok=True)
        self._file = open(Path(directory) / f"{worker_id}.jsonl", "a", buffering=1)  # flush every line
        self._lock = threading.Lock()  # parallel branches trace from their own threads

    def emit(self, event: str, **fields) -> None:
        line = json.dumps({"t": time.time(), "worker": self.worker_id, "event": event, **fields})
        with self._lock:
            self._file.write(line + "\n")

    def close(self) -> None:
        self._file.close()


class NoTracer:
    """Used when tracing is off."""

    def emit(self, event: str, **fields) -> None:
        pass

    def close(self) -> None:
        pass


def read_trace(directory) -> list[dict]:
    """Every event from every worker's file, in time order."""
    events = []
    for path in sorted(Path(directory).glob("*.jsonl")):
        for line in path.read_text().splitlines():
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                pass  # a line cut short by a kill
    events.sort(key=lambda e: e["t"])
    return events
