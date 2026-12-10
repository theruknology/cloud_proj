"""Part 9: steps that fan out, run side by side, and join."""
import threading
import time
from collections import Counter

import pytest

from durable import current_step_key, parallel, step, workflow
from durable.executor import run_claim, submit_workflow
from durable.store import Store


class Crash(BaseException):
    pass


calls = Counter()
keys = {}
undone = []
lock = threading.Lock()
barrier = None        # set by a test to prove branches overlap in time
crash_branch = None   # (dsn, workflow_id, branch): that branch crashes once the others are saved
fail_branch = None    # that branch raises an ordinary error


@pytest.fixture(autouse=True)
def reset():
    global barrier, crash_branch, fail_branch
    calls.clear()
    keys.clear()
    undone.clear()
    barrier = None
    crash_branch = None
    fail_branch = None


def journal_size(dsn, workflow_id):
    s = Store(dsn)
    try:
        return len(s.load_journal(workflow_id))
    finally:
        s.close()


@step
def before():
    with lock:
        calls["before"] += 1
    return "before"


@step
def after():
    with lock:
        calls["after"] += 1
    return "after"


def forget(result):
    with lock:
        undone.append(result)


@step(compensation=forget)
def branch(n, delay=0.0):
    with lock:
        calls[n] += 1
        keys[n] = current_step_key()
    if barrier is not None:
        barrier.wait(timeout=5)  # only passes if all branches are running at the same moment
    if crash_branch and crash_branch[2] == n:
        dsn, workflow_id, _ = crash_branch
        deadline = time.monotonic() + 5
        while journal_size(dsn, workflow_id) < 3 and time.monotonic() < deadline:
            time.sleep(0.02)  # wait until `before` and the two other branches are saved
        raise Crash()
    if fail_branch == n:
        raise ValueError(f"branch {n} broke")
    time.sleep(delay)
    return f"branch-{n}"


@workflow
def fan_out():
    first = before()
    middle = parallel(branch.bind(1), branch.bind(2), branch.bind(3))
    return [first, middle, after()]


@workflow
def slow_first():
    return parallel(branch.bind(1, delay=0.2), branch.bind(2), branch.bind(3))


@workflow
def nothing_to_do():
    return parallel()


def test_parallel_outside_a_workflow_just_runs_the_steps():
    assert parallel(branch.bind(1), branch.bind(2)) == ["branch-1", "branch-2"]


def test_bind_does_not_run_the_step():
    branch.bind(1)
    assert calls == {}


def test_results_come_back_in_the_order_the_steps_were_given(store):
    wf_id = submit_workflow(store, slow_first)

    run_claim(store, store.claim("worker-a", lease_seconds=10))

    # Branch 1 finished last, but is still first in the result.
    assert store.get_workflow(wf_id)["result"] == ["branch-1", "branch-2", "branch-3"]


def test_branches_really_run_at_the_same_time(store):
    global barrier
    barrier = threading.Barrier(3)
    submit_workflow(store, fan_out)

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "completed"


def test_each_branch_gets_its_own_step_number_and_key(store):
    wf_id = submit_workflow(store, fan_out)

    run_claim(store, store.claim("worker-a", lease_seconds=10))

    journal = store.load_journal(wf_id)
    assert [journal[n].step_name for n in range(1, 6)] == ["before", "branch", "branch", "branch", "after"]
    assert [journal[n].result for n in (2, 3, 4)] == ["branch-1", "branch-2", "branch-3"]
    assert keys == {1: f"{wf_id}:2", 2: f"{wf_id}:3", 3: f"{wf_id}:4"}


def test_an_empty_parallel_block_returns_an_empty_list(store):
    wf_id = submit_workflow(store, nothing_to_do)

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "completed"
    assert store.get_workflow(wf_id)["result"] == []


def test_after_a_crash_only_the_unfinished_branch_runs_again(store, dsn):
    global crash_branch
    wf_id = submit_workflow(store, fan_out)
    claim = store.claim("worker-a", lease_seconds=10)
    crash_branch = (dsn, wf_id, 2)
    with pytest.raises(Crash):
        run_claim(store, claim)
    assert sorted(store.load_journal(wf_id)) == [1, 2, 4]  # before, branch 1, branch 3

    crash_branch = None
    assert run_claim(store, claim) == "completed"

    assert calls == {"before": 1, 1: 1, 2: 2, 3: 1, "after": 1}
    assert store.get_workflow(wf_id)["result"] == ["before", ["branch-1", "branch-2", "branch-3"], "after"]


def test_under_restart_no_branch_is_saved(store, dsn):
    wf_id = submit_workflow(store, fan_out, strategy="restart")
    claim = store.claim("worker-a", lease_seconds=10)

    assert run_claim(store, claim) == "completed"

    assert store.load_journal(wf_id) == {}


def test_a_failed_branch_fails_the_workflow_after_the_others_finish(store):
    global fail_branch
    fail_branch = 2
    wf_id = submit_workflow(store, fan_out)

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "failed"

    assert "branch 2 broke" in store.get_workflow(wf_id)["error"]
    assert calls[1] == 1 and calls[3] == 1   # the healthy branches were allowed to finish
    assert calls["after"] == 0               # the workflow went no further
    assert sorted(undone) == ["branch-1", "branch-3"]  # and the finished branches were undone


def test_a_failed_branch_is_recorded_so_a_replay_would_not_try_it_again(store):
    global fail_branch
    fail_branch = 2
    wf_id = submit_workflow(store, fan_out)

    run_claim(store, store.claim("worker-a", lease_seconds=10))

    journal = store.load_journal(wf_id)
    assert "branch 2 broke" in journal[3].error
    assert journal[2].error is None and journal[4].error is None
