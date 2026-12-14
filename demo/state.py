"""Pure state reduction for the demo dashboard.

The browser never invents workflow transitions. These functions reduce the
runtime's own JSONL events into the progress and policy values it displays.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

from durable.adaptive import optimal_interval
from durable.metrics import compute_metrics


def workflow_events(trace: list[dict], workflow_id: str) -> list[dict]:
    return [event for event in trace if event.get("wf") == workflow_id]


def progress(trace: list[dict], workflow_id: str) -> dict[str, Any]:
    """Derive durable, executed, replayed, active and interrupted steps.

    A save event contains a count rather than step numbers. The executor saves
    every pending result in order, so folding step_end/save events recovers the
    exact set without another database write on the worker's execution path.
    """
    completed: set[int] = set()
    replayed: set[int] = set()
    durable: set[int] = set()
    active: dict[tuple[int, int], dict] = {}
    pending: dict[int, list[dict]] = defaultdict(list)
    saved_steps_reexecuted = 0
    latest_epoch = 0

    for event in workflow_events(trace, workflow_id):
        kind = event.get("event")
        epoch = int(event.get("epoch") or 0)
        step = event.get("step")
        latest_epoch = max(latest_epoch, epoch)
        if kind == "step_start":
            key = (epoch, int(step))
            active[key] = event
            if int(step) in durable:
                saved_steps_reexecuted += 1
        elif kind == "step_end":
            step = int(step)
            completed.add(step)
            active.pop((epoch, step), None)
            pending[epoch].append(event)
        elif kind == "step_failed":
            active.pop((epoch, int(step)), None)
        elif kind == "replayed":
            replayed.add(int(step))
        elif kind == "save":
            count = int(event.get("count") or 0)
            entries = pending[epoch]
            # All pending entries are committed together, not only the last N.
            durable.update(int(item["step"]) for item in entries)
            if count < len(entries):
                # Defensive fallback for a future partial-save implementation.
                durable.update(int(item["step"]) for item in entries[-count:])
            pending[epoch].clear()
        elif kind == "attempt_end":
            for key in [key for key in active if key[0] == epoch]:
                active.pop(key, None)

    # An open step from an older attempt was cut off by failure or fencing.
    interrupted = sorted(step for (epoch, step) in active if epoch < latest_epoch)
    current_active = [event for (epoch, _), event in active.items() if epoch == latest_epoch]
    unsaved_seconds = sum(
        float(event.get("seconds") or 0.0) for event in pending.get(latest_epoch, [])
    )
    return {
        "completed_steps": sorted(completed),
        "replayed_steps": sorted(replayed),
        "journal_steps_from_trace": sorted(durable),
        "interrupted_steps": interrupted,
        "active_steps": [
            {"step": int(event["step"]), "worker": event.get("worker"), "epoch": int(event.get("epoch") or 0)}
            for event in sorted(current_active, key=lambda item: item["step"])
        ],
        "saved_steps_reexecuted": saved_steps_reexecuted,
        "unsaved_seconds": unsaved_seconds,
        "latest_epoch": latest_epoch,
    }


def adaptive_policy(
    trace: list[dict], workflow_id: str, owner: str | None, mtbf_seconds: float, unsaved_seconds: float
) -> dict[str, float] | None:
    """Reconstruct the current worker's save-cost estimate from its own saves."""
    costs: dict[str, float] = {}
    latest_worker = owner
    for event in workflow_events(trace, workflow_id):
        worker = event.get("worker")
        if worker:
            latest_worker = owner or worker
        if event.get("event") == "save" and worker:
            old = costs.get(worker, 0.005)
            measured = float(event.get("seconds") or 0.0)
            costs[worker] = old + 0.2 * (measured - old)
    cost = costs.get(latest_worker or "", 0.005)
    return {
        "save_cost_ms": round(cost * 1000, 3),
        "mtbf_seconds": round(max(mtbf_seconds, 0.0), 3),
        "target_interval_seconds": round(optimal_interval(cost, max(mtbf_seconds, 0.0)), 3),
        "unsaved_seconds": round(unsaved_seconds, 3),
    }


def measured_metrics(workflow: dict, trace: list[dict]) -> dict:
    return compute_metrics([workflow], workflow_events(trace, workflow["id"]))


def run_phase(workflow: dict | None, injected: bool, error: str | None = None) -> str:
    if error:
        return "error"
    if not workflow:
        return "preparing"
    status = workflow.get("status")
    if status == "completed":
        return "completed"
    if status == "failed":
        return "error"
    if injected and int(workflow.get("epoch") or 0) == 1:
        return "waiting_lease"
    if injected and int(workflow.get("epoch") or 0) > 1:
        return "recovering"
    return "executing"
