"""Part 16: the comparison harness. Its trace handling is tested here; the system itself needs Docker."""
from baselines.dbos_bench import number_attempts


def event(worker, kind, wf="wf-1"):
    return {"t": 0.0, "worker": worker, "event": kind, "wf": wf, "epoch": 0}


def test_each_attempt_start_begins_the_workflows_next_attempt():
    trace = number_attempts([
        event("a", "attempt_start"), event("a", "step_start"),
        event("b", "attempt_start"), event("b", "step_start"),
    ])
    assert [e["epoch"] for e in trace] == [1, 1, 2, 2]


def test_a_workers_late_events_stay_with_the_attempt_it_started():
    trace = number_attempts([
        event("a", "attempt_start"), event("b", "attempt_start"),
        event("a", "step_end"),      # the first worker was only frozen, and wakes up
    ])
    assert trace[2]["epoch"] == 1


def test_workflows_are_numbered_separately():
    trace = number_attempts([event("a", "attempt_start", "wf-1"), event("a", "attempt_start", "wf-2")])
    assert [e["epoch"] for e in trace] == [1, 1]
