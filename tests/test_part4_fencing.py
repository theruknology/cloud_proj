"""Part 4: a worker that lost its lease cannot write anything, even if it is still running."""
from collections import Counter

import pytest

from durable import step, workflow
from durable.errors import FencedError
from durable.executor import run_claim, submit_workflow


@pytest.fixture
def taken_over(make_store, clock):
    """A workflow claimed by worker A, then taken over by worker B after A's lease ran out."""
    store = make_store(clock)
    wf_id = store.submit("job", {})
    old = store.claim("worker-a", lease_seconds=10)
    clock.advance(11)
    new = store.claim("worker-b", lease_seconds=10)
    return store, wf_id, old, new


def test_old_epoch_cannot_write_the_journal(taken_over):
    store, wf_id, old, _ = taken_over

    with pytest.raises(FencedError):
        store.append_journal(wf_id, old.epoch, 1, "charge_card", "zombie result")

    assert store.load_journal(wf_id) == {}


def test_old_epoch_cannot_complete_the_workflow(taken_over):
    store, wf_id, old, _ = taken_over

    with pytest.raises(FencedError):
        store.complete(wf_id, old.epoch, "zombie result")

    assert store.get_workflow(wf_id)["status"] == "running"


def test_old_epoch_cannot_fail_the_workflow(taken_over):
    store, wf_id, old, _ = taken_over

    with pytest.raises(FencedError):
        store.fail(wf_id, old.epoch, "zombie error")

    assert store.get_workflow(wf_id)["status"] == "running"


def test_old_epoch_cannot_renew_the_lease(taken_over, clock):
    store, wf_id, old, new = taken_over
    lease_before = store.get_workflow(wf_id)["lease_expires_at"]

    clock.advance(5)
    assert store.renew_lease(wf_id, old.epoch, lease_seconds=10) is False

    assert store.get_workflow(wf_id)["lease_expires_at"] == lease_before


def test_the_new_owner_can_still_write(taken_over):
    store, wf_id, _, new = taken_over

    store.append_journal(wf_id, new.epoch, 1, "charge_card", "real result")
    store.complete(wf_id, new.epoch, "done")

    assert store.load_journal(wf_id)[1].result == "real result"
    assert store.get_workflow(wf_id)["status"] == "completed"


def test_nothing_can_be_written_to_a_finished_workflow(store):
    wf_id = store.submit("job", {})
    claim = store.claim("worker-a", lease_seconds=10)
    store.complete(wf_id, claim.epoch, "done")

    with pytest.raises(FencedError):
        store.append_journal(wf_id, claim.epoch, 1, "late_step", None)
    with pytest.raises(FencedError):
        store.fail(wf_id, claim.epoch, "late error")


# -- the full zombie story, through the executor -----------------------------

calls = Counter()
during_slow_step = None  # set by the test: what happens while worker A is "frozen"


@step
def quick():
    calls["quick"] += 1
    return "quick"


@step
def slow():
    calls["slow"] += 1
    if during_slow_step and calls["slow"] == 1:
        during_slow_step()
    return f"slow, attempt {calls['slow']}"


@workflow
def quick_then_slow():
    return [quick(), slow()]


def test_a_frozen_worker_that_wakes_up_is_fenced_off(make_store, clock):
    global during_slow_step
    calls.clear()
    store_a, store_b = make_store(clock), make_store(clock)
    wf_id = submit_workflow(store_a, quick_then_slow)
    outcome = {}

    def freeze_a_and_let_b_take_over():
        clock.advance(11)  # A is frozen, sends no heartbeats, its lease runs out
        outcome["b"] = run_claim(store_b, store_b.claim("worker-b", lease_seconds=10))

    during_slow_step = freeze_a_and_let_b_take_over
    try:
        outcome["a"] = run_claim(store_a, store_a.claim("worker-a", lease_seconds=10))
    finally:
        during_slow_step = None

    assert outcome == {"a": "fenced", "b": "completed"}
    wf = store_a.get_workflow(wf_id)
    assert wf["status"] == "completed"
    assert wf["result"] == ["quick", "slow, attempt 2"]  # B's result; A's attempt 1 was rejected
    assert calls["quick"] == 1
