"""Controller validation and worker/ownership mapping for the browser demo."""
from datetime import datetime, timezone

import pytest

from demo.service import ComposeStack, DemoService


def test_demo_stack_is_isolated_from_experiment_containers():
    stack = ComposeStack()
    assert stack.project == "durable-demo"
    assert stack.pg_port == 58440
    assert stack.environment["TRACE_DIR"] == "/trace/live"
    assert stack.environment["LEASE"] == "2"
    assert stack.environment["COMPOSE_FILE"] == "docker-compose.yml"
    assert stack.trace_root.is_relative_to(stack.trace_root.home() / ".cache" / "durable-demo")
    assert not str(stack.trace_root).startswith("/tmp/opencode")


def test_modest_lab_latency_uses_the_existing_q10_delay_relay():
    stack = ComposeStack()
    stack.db_delay_ms = 5
    assert stack.environment["COMPOSE_FILE"].endswith("docker-compose.delay.yml")
    assert stack.environment["DB_DELAY_MS"] == "5"  # 5 ms each way = 10 ms round trip


def test_chain_submission_has_the_complete_runtime_input_envelope():
    class CaptureStore:
        def submit(self, *args, **kwargs):
            self.call = (args, kwargs)

    store = CaptureStore()
    ComposeStack().submit(store, "wf-demo", "adaptive", [0.6, 0.6])
    args, kwargs = store.call
    assert args[0] == "chain"
    assert args[1] == {"args": [[0.6, 0.6]], "kwargs": {}}
    assert kwargs == {"workflow_id": "wf-demo", "strategy": "adaptive"}


@pytest.mark.parametrize("strategy", ["oracle:2", "every_k:999", "not-a-strategy"])
def test_lab_rejects_strategies_outside_the_allowlist(strategy):
    service = DemoService()
    with pytest.raises(ValueError):
        service.start_run("lab", strategy=strategy)
    assert service.busy is False


def test_lab_rejects_unreliable_or_arbitrary_failure_controls():
    service = DemoService()
    with pytest.raises(ValueError):
        service.start_run("lab", failure="partition")
    with pytest.raises(ValueError):
        service.start_run("lab", fail_step=99)
    with pytest.raises(ValueError):
        service.start_run("lab", db_delay_ms=50)


def test_build_run_maps_actual_container_hostnames_to_worker_labels():
    service = DemoService()
    now = datetime.now(timezone.utc)
    workflow = {
        "id": "wf-1", "status": "running", "owner": "abc123-1", "epoch": 1,
        "lease_expires_at": now, "created_at": now, "started_at": now, "finished_at": None,
        "result": None, "error": None,
    }
    trace = [{"event": "step_start", "wf": "wf-1", "worker": "abc123-1", "epoch": 1, "step": 3, "t": now.timestamp()}]
    workers = [{"hostname": "abc123", "container": "container-id", "name": "durable-demo-worker-1", "status": "running"}]
    config = {"scenario": "lab", "strategy": "adaptive", "failure": "crash", "fail_step": 6}

    run = service._build_run(workflow, trace, workers, config, 12, False, [], 120, now.timestamp(), None)

    assert run["workers"][0]["id"] == "abc123-1"
    assert run["workers"][0]["label"] == "worker-01"
    assert run["workers"][0]["activity"] == "executing"
    assert run["workers"][0]["step"] == 3
    assert run["active_steps"] == [{"step": 3, "worker": "abc123-1", "epoch": 1}]
    assert run["phase"] == "executing"
    assert run["metrics"]["replayed_steps_count"] == 0
