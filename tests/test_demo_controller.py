"""Exercise the scenario controller with a deterministic fake Docker boundary.

This checks control flow and recording rules. It is not a claim of live Docker validation.
"""
import json
import time
from datetime import datetime, timezone

import pytest

import demo.service as service_module
from demo.service import DemoService


class FakeStack:
    dsn = "postgresql://fake/demo"
    trace_dir = "unused"

    def __init__(self):
        self.killed = None
        self.injected = False
        self.trace = []
        now = datetime.now(timezone.utc)
        self.workflow = {
            "id": "demo-fake", "status": "running", "owner": "host0-1", "epoch": 1,
            "lease_expires_at": now, "created_at": now, "started_at": now, "finished_at": None,
            "result": None, "error": None,
        }

    def prepare(self, db_delay_ms=0):
        self.db_delay_ms = db_delay_ms

    def submit(self, store, workflow_id, strategy, durations):
        self.workflow["id"] = workflow_id
        self.trace = [{"event": "step_start", "wf": workflow_id, "worker": "host0-1", "epoch": 1, "step": 9, "name": "compute", "t": time.time()}]

    def workers(self):
        return [
            {
                "hostname": f"host{index}", "container": f"container-{index}",
                "name": f"durable-demo-worker-{index + 1}",
                "status": "exited" if self.injected and index == 0 else "running",
            }
            for index in range(6)
        ]

    def inject_crash(self, container):
        self.killed = container
        self.injected = True
        now = datetime.now(timezone.utc)
        self.workflow.update(owner="host1-1", epoch=2, status="completed", finished_at=now, result=30)
        workflow_id = self.workflow["id"]
        self.trace.extend([
            {"event": "attempt_start", "wf": workflow_id, "worker": "host1-1", "epoch": 2, "workflow": "chain", "strategy": "adaptive", "t": time.time()},
            {"event": "attempt_end", "wf": workflow_id, "worker": "host1-1", "epoch": 2, "outcome": "completed", "t": time.time()},
        ])

    def inject_freeze(self, container):
        raise AssertionError("the main demo must use a crash")

    def unfreeze(self, container):
        return None


class FakeStore:
    def __init__(self, stack):
        self.stack = stack

    def get_workflow(self, workflow_id):
        return dict(self.stack.workflow)

    def failure_stats(self, window):
        return (1, 10.0) if self.stack.injected else (0, 2.0)

    def close(self):
        return None


def test_controller_requires_real_injection_and_takeover_before_recording(monkeypatch, tmp_path):
    stack = FakeStack()
    monkeypatch.setattr(service_module, "Store", lambda dsn: FakeStore(stack))
    monkeypatch.setattr(service_module, "read_trace", lambda path: list(stack.trace))
    recording = tmp_path / "verified.json"
    monkeypatch.setattr(service_module, "RECORDING_PATH", recording)
    service = DemoService(stack=stack)

    service._execute_one({"scenario": "demo", "strategy": "adaptive", "failure": "crash", "fail_step": 9})

    assert stack.killed == "container-0"
    assert service.phase == "completed"
    assert service.run["epoch"] == 2
    assert service.run["owner"] == "host1-1"
    assert service.run["metrics"]["takeovers"] == 1
    assert service.run["workers"][0]["status"] == "exited"
    assert json.loads(recording.read_text())["kind"] == "real-docker-run"


def test_completion_without_the_intended_failure_is_not_a_verified_success(monkeypatch, tmp_path):
    stack = FakeStack()
    stack.workflow["status"] = "completed"
    stack.workflow["finished_at"] = datetime.now(timezone.utc)
    monkeypatch.setattr(service_module, "Store", lambda dsn: FakeStore(stack))
    monkeypatch.setattr(service_module, "read_trace", lambda path: [])
    recording = tmp_path / "verified.json"
    monkeypatch.setattr(service_module, "RECORDING_PATH", recording)
    service = DemoService(stack=stack)

    with pytest.raises(RuntimeError, match="before the intended failure"):
        service._execute_one({"scenario": "demo", "strategy": "adaptive", "failure": "crash", "fail_step": 9})
    assert not recording.exists()
