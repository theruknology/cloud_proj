"""Turns one run's database rows, traces and mock-service counts into metrics.

Pure functions: nothing here talks to Docker or Postgres, so it is tested
with hand-written data.
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime


def percentile(values, p: float):
    """Nearest-rank percentile: the smallest value that at least p% of values do not exceed."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def _seconds(value) -> float:
    return value.timestamp() if isinstance(value, datetime) else float(value)


def _mean(values):
    return sum(values) / len(values) if values else None


def compute_metrics(workflows: list[dict], trace: list[dict], mock_stats: dict | None = None) -> dict:
    """Metrics for one run.

    workflows   rows of the workflows table (id, created_at, finished_at, status, epoch)
    trace       every worker's trace events, in time order
    mock_stats  the mock service's counters, if the workload used it
    """
    completed = [w for w in workflows if w["status"] == "completed"]
    failed = [w for w in workflows if w["status"] == "failed"]
    durations = [_seconds(w["finished_at"]) - _seconds(w["created_at"]) for w in completed]

    makespan = None
    if completed:
        makespan = max(_seconds(w["finished_at"]) for w in completed) - min(_seconds(w["created_at"]) for w in workflows)

    metrics = {
        "submitted": len(workflows),
        "completed": len(completed),
        "failed": len(failed),
        "unfinished": len(workflows) - len(completed) - len(failed),
        "completion_seconds": {
            "mean": _mean(durations),
            "p50": percentile(durations, 50),
            "p99": percentile(durations, 99),
            "max": max(durations) if durations else None,
        },
        "makespan_seconds": makespan,
        "throughput_per_second": len(completed) / makespan if makespan else None,
        # Every claim after the first means a worker was lost (or thought to be).
        "takeovers": sum(max(w["epoch"] - 1, 0) for w in workflows),
    }
    # Time a worker actually spent on each workflow: from its first claim, not from submission.
    first_claim = {}
    for e in trace:
        if e["event"] == "attempt_start":
            first_claim.setdefault(e["wf"], e["t"])
    run_times = [_seconds(w["finished_at"]) - first_claim[w["id"]] for w in completed if w["id"] in first_claim]
    metrics["run_seconds"] = {
        "mean": _mean(run_times),
        "p50": percentile(run_times, 50),
        "p95": percentile(run_times, 95),
        "p99": percentile(run_times, 99),
        "max": max(run_times) if run_times else None,
        "values": sorted(run_times),
    }
    metrics.update(_work_metrics(trace))
    metrics.update(_recovery_metrics(trace))
    metrics.update(_save_metrics(trace))
    stats = mock_stats or {}
    metrics["duplicate_attempts"] = stats.get("duplicate_attempts")
    metrics["duplicate_effects"] = stats.get("duplicate_effects")
    return metrics


def _work_metrics(trace: list[dict]) -> dict:
    """How much step work was done, and how much of it was done more than once."""
    runs = defaultdict(list)   # (workflow, step) -> seconds of each finished run, in time order
    started, finished = set(), set()
    for e in trace:
        key = (e.get("wf"), e.get("epoch"), e.get("step"))
        if e["event"] == "step_start":
            started.add(key)
        elif e["event"] == "step_end":
            finished.add(key)
            runs[(e["wf"], e["step"])].append(e["seconds"])
        elif e["event"] == "step_failed":
            finished.add(key)
    return {
        "executed_step_seconds": sum(sum(r) for r in runs.values()),
        # Of several finished runs of the same step, only the last one counted.
        "wasted_step_seconds": sum(sum(r[:-1]) for r in runs.values()),
        "repeated_steps": sum(len(r) - 1 for r in runs.values()),
        # Started but never finished: the worker died (or was fenced) mid-step.
        "interrupted_steps": len(started - finished),
    }


def _recovery_metrics(trace: list[dict]) -> dict:
    """Time from a worker's last sign of life on a workflow to the next worker claiming it.

    Only signs of life before the claim count: a frozen worker that wakes up
    after being replaced keeps writing events, and those are not part of the gap.
    """
    events = defaultdict(list)   # workflow -> (time, epoch) of every event
    claims = []                  # (workflow, epoch, time) of every attempt_start
    for e in trace:
        if "wf" not in e:
            continue
        events[e["wf"]].append((e["t"], e["epoch"]))
        if e["event"] == "attempt_start":
            claims.append((e["wf"], e["epoch"], e["t"]))
    gaps = []
    for workflow, epoch, at in claims:
        earlier = [t for t, ep in events[workflow] if ep < epoch and t <= at]
        if earlier:
            gaps.append(at - max(earlier))
    return {"recovery_seconds": {"count": len(gaps), "mean": _mean(gaps), "max": max(gaps) if gaps else None}}


def _save_metrics(trace: list[dict]) -> dict:
    saves = [e for e in trace if e["event"] == "save"]
    total = sum(e["seconds"] for e in saves)
    return {
        "saves": len(saves),
        "steps_saved": sum(e["count"] for e in saves),
        "save_seconds_total": total,
        "save_seconds_mean": total / len(saves) if saves else None,
    }
