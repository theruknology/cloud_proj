"""The dashboard derives its claims from real runtime traces, not timers."""
from datetime import datetime, timedelta, timezone

import pytest

from demo.state import adaptive_policy, measured_metrics, progress, run_phase


def event(kind, epoch=1, worker="worker-a-1", t=1.0, **fields):
    return {"event": kind, "wf": "wf-demo", "epoch": epoch, "worker": worker, "t": t, **fields}


def crashed_chain_trace():
    trace = [event("attempt_start", workflow="chain", strategy="every_k:4")]
    at = 1.0
    for step in range(1, 7):
        trace.append(event("step_start", step=step, name="compute", t=at))
        if step == 6:
            break  # SIGKILL lands here: no step_end and no attempt_end.
        trace.append(event("step_end", step=step, name="compute", seconds=0.5, t=at + 0.5))
        if step == 4:
            trace.append(event("save", count=4, seconds=0.004, t=at + 0.51))
        at += 1
    trace.append(event("attempt_start", epoch=2, worker="worker-b-1", workflow="chain", strategy="every_k:4", t=8))
    for step in range(1, 5):
        trace.append(event("replayed", epoch=2, worker="worker-b-1", step=step, name="compute", t=8 + step * 0.01))
    for step in (5, 6):
        trace.append(event("step_start", epoch=2, worker="worker-b-1", step=step, name="compute", t=9 + step))
        trace.append(event("step_end", epoch=2, worker="worker-b-1", step=step, name="compute", seconds=0.5, t=9.5 + step))
    trace.append(event("save", epoch=2, worker="worker-b-1", count=2, seconds=0.004, t=15))
    return trace


def test_crash_reduction_distinguishes_durable_unsaved_replayed_and_interrupted():
    state = progress(crashed_chain_trace(), "wf-demo")

    assert state["journal_steps_from_trace"] == [1, 2, 3, 4, 5, 6]
    assert state["replayed_steps"] == [1, 2, 3, 4]
    assert state["interrupted_steps"] == [6]
    assert state["active_steps"] == []
    assert state["completed_steps"] == [1, 2, 3, 4, 5, 6]
    assert state["saved_steps_reexecuted"] == 0
    assert state["latest_epoch"] == 2


def test_reexecution_of_an_already_saved_step_is_counted_separately():
    trace = [
        event("step_start", step=1), event("step_end", step=1, seconds=0.1),
        event("save", count=1, seconds=0.003),
        event("step_start", step=1, epoch=2, worker="worker-b-1"),
    ]
    assert progress(trace, "wf-demo")["saved_steps_reexecuted"] == 1


def test_adaptive_values_use_the_workers_measured_save_cost_and_live_mtbf():
    trace = [event("save", count=2, seconds=0.010)]
    policy = adaptive_policy(trace, "wf-demo", "worker-a-1", mtbf_seconds=60, unsaved_seconds=0.5)

    assert policy["save_cost_ms"] == pytest.approx(6.0)  # 5 ms prior, EWMA weight 0.2
    assert policy["mtbf_seconds"] == 60
    assert policy["target_interval_seconds"] == pytest.approx((2 * 0.006 * 60) ** 0.5, abs=0.001)
    assert policy["unsaved_seconds"] == 0.5


def test_metrics_reuse_the_study_harness():
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    workflow = {
        "id": "wf-demo", "status": "completed", "created_at": created,
        "started_at": created, "finished_at": created + timedelta(seconds=16), "epoch": 2,
    }
    metrics = measured_metrics(workflow, crashed_chain_trace())

    assert metrics["completion_seconds"]["mean"] == 16
    assert metrics["takeovers"] == 1
    assert metrics["saves"] == 2
    assert metrics["steps_saved"] == 6
    assert metrics["repeated_steps"] == 1  # step 5 was finished but not durable
    assert metrics["interrupted_steps"] == 1  # step 6 was in flight at SIGKILL


def test_phase_comes_from_database_epoch_and_actual_injection():
    running = {"status": "running", "epoch": 1}
    assert run_phase(running, injected=False) == "executing"
    assert run_phase(running, injected=True) == "waiting_lease"
    assert run_phase({"status": "running", "epoch": 2}, injected=True) == "recovering"
    assert run_phase({"status": "completed", "epoch": 2}, injected=True) == "completed"
