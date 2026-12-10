"""Part 5: the worker loop, heartbeats, and a real process being killed."""
import os
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import psycopg

from durable import step, workflow
from durable.executor import submit_workflow
from durable.worker import Worker
from tests.sample_workflows import traced_abc

ROOT = Path(__file__).parent.parent
calls = Counter()


def wait_until(condition, timeout=15.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


@step
def hello(name):
    return f"hello {name}"


@workflow
def greet(name):
    return hello(name)


@step
def long_step():
    time.sleep(0.8)
    return "finished"


@workflow
def long_job():
    return long_step()


def test_run_once_does_nothing_when_there_is_no_work(store, dsn):
    worker = Worker(dsn, "worker-a")
    try:
        assert worker.run_once() is None
    finally:
        worker.close()


def test_run_once_runs_one_workflow(store, dsn):
    wf_id = submit_workflow(store, greet, "team")
    worker = Worker(dsn, "worker-a")
    try:
        assert worker.run_once() == "completed"
    finally:
        worker.close()

    assert store.get_workflow(wf_id)["result"] == "hello team"


def test_heartbeats_keep_a_long_step_from_being_taken_over(store, dsn):
    """The step takes 0.8 s but the lease is only 0.3 s. Heartbeats must keep renewing it."""
    wf_id = submit_workflow(store, long_job)
    worker = Worker(dsn, "worker-a", lease_seconds=0.3, heartbeat_seconds=0.05)
    outcome = []
    thread = threading.Thread(target=lambda: outcome.append(worker.run_once()))
    thread.start()
    try:
        wait_until(lambda: store.get_workflow(wf_id)["status"] == "running", what="worker to claim")
        stolen = []
        while thread.is_alive():
            stolen.append(store.claim("worker-b", lease_seconds=0.3))
            time.sleep(0.05)
    finally:
        thread.join()
        worker.close()

    assert all(claim is None for claim in stolen)
    assert len(stolen) > 5  # we really did keep trying during the step
    assert outcome == ["completed"]


@step
def lose_ownership_then_linger(dsn, workflow_id):
    calls["first"] += 1
    with psycopg.connect(dsn, autocommit=True) as conn:  # someone else takes the workflow over
        conn.execute("UPDATE workflows SET epoch = epoch + 1, owner = 'worker-b' WHERE id = %s", (workflow_id,))
    time.sleep(0.4)  # long enough for a heartbeat to notice
    return "first"


@step(idempotent=False)
def must_not_run():
    calls["second"] += 1


@workflow
def loses_ownership(dsn, workflow_id):
    lose_ownership_then_linger(dsn, workflow_id)
    must_not_run()


def test_a_worker_that_learns_it_was_fenced_starts_no_more_steps(store, dsn):
    calls.clear()
    submit_workflow(store, loses_ownership, dsn, "wf-1", workflow_id="wf-1")
    worker = Worker(dsn, "worker-a", lease_seconds=5, heartbeat_seconds=0.05)
    try:
        assert worker.run_once() == "fenced"
    finally:
        worker.close()

    assert calls == {"first": 1}


def start_worker_process(dsn, worker_id):
    return subprocess.Popen(
        [
            sys.executable, "-m", "durable.worker",
            "--dsn", dsn,
            "--id", worker_id,
            "--module", "tests.sample_workflows",
            "--lease", "1",
            "--poll", "0.1",
        ],
        cwd=ROOT,
    )


def test_killed_worker_process_is_replaced_and_finished_steps_are_not_repeated(store, dsn, tmp_path):
    trace = tmp_path / "trace.txt"
    trace.touch()
    wf_id = submit_workflow(store, traced_abc, str(trace))

    first = start_worker_process(dsn, "worker-1")
    second = None
    try:
        # Worker 1 finishes step a and is in the middle of step b.
        wait_until(lambda: trace.read_text().split() == ["a", "b"], what="worker 1 to reach step b")
        first.send_signal(signal.SIGKILL)
        first.wait()
        assert store.get_workflow(wf_id)["status"] == "running"  # nobody told the database

        Path(str(trace) + ".go").touch()  # step b may now finish
        second = start_worker_process(dsn, "worker-2")
        wait_until(lambda: store.get_workflow(wf_id)["status"] == "completed", what="worker 2 to finish")
    finally:
        for proc in (first, second):
            if proc and proc.poll() is None:
                proc.kill()
                proc.wait()

    wf = store.get_workflow(wf_id)
    assert wf["result"] == ["a", "b", "c"]
    assert wf["epoch"] == 2  # claimed twice: worker 1, then worker 2
    ran = Counter(trace.read_text().split())
    assert ran == {"a": 1, "b": 2, "c": 1}  # a was not repeated; b was interrupted and redone


def test_executor_runs_no_step_once_it_is_told_it_is_fenced(store):
    from durable.executor import run_claim

    calls.clear()
    submit_workflow(store, loses_ownership, "unused", "unused")
    claim = store.claim("worker-a", lease_seconds=10)

    assert run_claim(store, claim, is_fenced=lambda: True) == "fenced"

    assert calls == {}
