"""Part 11a: every worker writes a trace of what it did, so runs can be measured afterwards."""
import pytest

from durable import parallel, step, workflow
from durable.executor import run_claim, submit_workflow
from durable.trace import Tracer, read_trace
from durable.worker import Worker


class Crash(BaseException):
    pass


crash_in_second = False


@step
def one():
    return 1


@step
def two():
    if crash_in_second:
        raise Crash()
    return 2


@workflow
def one_two():
    return [one(), two()]


@workflow
def side_by_side():
    return parallel(one.bind(), two.bind())


def shape(events):
    """The trace without its timings: (event, step number) pairs."""
    return [(e["event"], e.get("step")) for e in events]


def test_tracer_writes_one_json_line_per_event(tmp_path):
    tracer = Tracer(tmp_path, "worker-a")
    tracer.emit("step_end", wf="w1", step=1, seconds=0.5)
    tracer.emit("save", wf="w1", count=1)
    tracer.close()

    events = read_trace(tmp_path)
    assert [(e["event"], e["worker"]) for e in events] == [("step_end", "worker-a"), ("save", "worker-a")]
    assert events[0]["seconds"] == 0.5
    assert events[0]["t"] <= events[1]["t"]  # each event carries the wall-clock time


def test_traces_of_several_workers_are_merged_in_time_order(tmp_path):
    a, b = Tracer(tmp_path, "worker-a"), Tracer(tmp_path, "worker-b")
    a.emit("first")
    b.emit("second")
    a.emit("third")
    a.close(), b.close()

    assert [e["event"] for e in read_trace(tmp_path)] == ["first", "second", "third"]


def test_a_run_is_traced_from_claim_to_completion(store, tmp_path):
    tracer = Tracer(tmp_path, "worker-a")
    wf_id = submit_workflow(store, one_two)
    claim = store.claim("worker-a", lease_seconds=10)

    run_claim(store, claim, tracer=tracer)
    tracer.close()

    events = read_trace(tmp_path)
    assert shape(events) == [
        ("attempt_start", None),
        ("step_start", 1), ("step_end", 1), ("save", None),
        ("step_start", 2), ("step_end", 2), ("save", None),
        ("attempt_end", None),
    ]
    assert all(e["wf"] == wf_id and e["epoch"] == 1 for e in events)
    assert events[0]["workflow"] == "one_two" and events[0]["strategy"] == "every_step"
    assert events[2]["name"] == "one" and events[2]["seconds"] >= 0
    assert events[3]["count"] == 1 and events[3]["seconds"] >= 0  # how many steps were saved, and how long it took
    assert events[-1]["outcome"] == "completed"


def test_replayed_steps_are_traced_as_replayed_not_as_run(store, tmp_path):
    global crash_in_second
    tracer = Tracer(tmp_path, "worker-a")
    submit_workflow(store, one_two)
    claim = store.claim("worker-a", lease_seconds=10)
    crash_in_second = True
    try:
        with pytest.raises(Crash):
            run_claim(store, claim, tracer=tracer)
    finally:
        crash_in_second = False
    run_claim(store, claim, tracer=tracer)
    tracer.close()

    assert shape(read_trace(tmp_path)) == [
        ("attempt_start", None), ("step_start", 1), ("step_end", 1), ("save", None),
        ("step_start", 2),                                    # the crash: a start with no end
        ("attempt_start", None), ("replayed", 1),
        ("step_start", 2), ("step_end", 2), ("save", None), ("attempt_end", None),
    ]


def test_parallel_branches_are_traced(store, tmp_path):
    tracer = Tracer(tmp_path, "worker-a")
    submit_workflow(store, side_by_side)

    run_claim(store, store.claim("worker-a", lease_seconds=10), tracer=tracer)
    tracer.close()

    events = shape(read_trace(tmp_path))
    assert sorted(e for e in events if e[0] in ("step_start", "step_end")) == [
        ("step_end", 1), ("step_end", 2), ("step_start", 1), ("step_start", 2),
    ]


def test_a_worker_given_a_trace_directory_writes_its_own_file(store, dsn, tmp_path):
    submit_workflow(store, one_two)
    worker = Worker(dsn, "worker-a", trace_dir=tmp_path)
    try:
        assert worker.run_once() == "completed"
    finally:
        worker.close()

    assert (tmp_path / "worker-a.jsonl").exists()
    assert read_trace(tmp_path)[-1]["outcome"] == "completed"
