"""Part 2: after a crash, a re-run skips finished steps and reuses their results."""
import itertools
from collections import Counter

import pytest

from durable import current_step_key, step, workflow
from durable.executor import run_claim, submit_workflow


class Crash(BaseException):
    """Stands in for the process dying: the runtime must not catch it."""


calls = Counter()
keys = []
receipt_numbers = itertools.count(1)
crash_in_shipping = False


@pytest.fixture(autouse=True)
def reset():
    global crash_in_shipping, receipt_numbers
    calls.clear()
    keys.clear()
    receipt_numbers = itertools.count(1)
    crash_in_shipping = False


@step(idempotent=False)
def charge_card(amount):
    calls["charge_card"] += 1
    keys.append(current_step_key())
    return {"receipt": next(receipt_numbers), "amount": amount}


@step
def reserve_stock(item):
    calls["reserve_stock"] += 1
    return f"reserved {item}"


@step
def book_shipping(item):
    calls["book_shipping"] += 1
    if crash_in_shipping:
        raise Crash()
    return "tracking-1"


@workflow(name="replay_test_order")
def place_order(item, amount):
    payment = charge_card(amount)
    reserve_stock(item)
    tracking = book_shipping(item)
    return {"receipt": payment["receipt"], "tracking": tracking}


@step
def declined():
    raise ValueError("card declined")


@workflow
def failing_order():
    declined()


@step
def returns_a_set():
    return {1, 2, 3}


@workflow
def unserialisable():
    returns_a_set()


def test_a_step_called_outside_a_workflow_just_runs():
    assert reserve_stock("book") == "reserved book"


def test_workflow_runs_all_steps_and_completes(store):
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    claim = store.claim("worker-a", lease_seconds=10)

    assert run_claim(store, claim) == "completed"

    wf = store.get_workflow(wf_id)
    assert wf["status"] == "completed"
    assert wf["result"] == {"receipt": 1, "tracking": "tracking-1"}
    assert calls == {"charge_card": 1, "reserve_stock": 1, "book_shipping": 1}


def test_every_finished_step_is_journaled_in_order(store):
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    run_claim(store, store.claim("worker-a", lease_seconds=10))

    journal = store.load_journal(wf_id)
    assert [journal[n].step_name for n in (1, 2, 3)] == ["charge_card", "reserve_stock", "book_shipping"]
    assert journal[1].result == {"receipt": 1, "amount": 30}


def test_a_crash_leaves_the_finished_steps_in_the_journal(store):
    global crash_in_shipping
    crash_in_shipping = True
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    claim = store.claim("worker-a", lease_seconds=10)

    with pytest.raises(Crash):
        run_claim(store, claim)

    assert sorted(store.load_journal(wf_id)) == [1, 2]
    assert store.get_workflow(wf_id)["status"] == "running"


def test_rerun_after_a_crash_does_not_repeat_finished_steps(store):
    global crash_in_shipping
    crash_in_shipping = True
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    claim = store.claim("worker-a", lease_seconds=10)
    with pytest.raises(Crash):
        run_claim(store, claim)

    crash_in_shipping = False
    assert run_claim(store, claim) == "completed"

    assert calls["charge_card"] == 1
    assert calls["reserve_stock"] == 1
    assert calls["book_shipping"] == 2  # the interrupted attempt, then the real one
    # The replayed charge returned the saved receipt, not a new one.
    assert store.get_workflow(wf_id)["result"] == {"receipt": 1, "tracking": "tracking-1"}


def test_idempotency_key_names_the_workflow_and_step(store):
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    run_claim(store, store.claim("worker-a", lease_seconds=10))

    assert keys == [f"{wf_id}:1"]


def test_idempotency_key_is_none_outside_a_workflow():
    assert current_step_key() is None


def test_a_step_error_fails_the_workflow(store):
    wf_id = submit_workflow(store, failing_order)

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "failed"

    wf = store.get_workflow(wf_id)
    assert wf["status"] == "failed"
    assert "card declined" in wf["error"]


def test_code_that_no_longer_matches_the_journal_fails_the_workflow(store):
    wf_id = submit_workflow(store, place_order, "book", amount=30)
    claim = store.claim("worker-a", lease_seconds=10)
    # The journal says step 1 was something else, as if the code had changed.
    store.append_journal(wf_id, claim.epoch, 1, "send_email", None)

    assert run_claim(store, claim) == "failed"

    assert "non-deterministic" in store.get_workflow(wf_id)["error"].lower()
    assert calls["charge_card"] == 0


def test_a_result_that_cannot_be_saved_fails_the_workflow(store):
    wf_id = submit_workflow(store, unserialisable)

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "failed"

    assert "json" in store.get_workflow(wf_id)["error"].lower()


def test_an_unknown_workflow_name_fails_the_workflow(store):
    wf_id = store.submit("no_such_workflow", {"args": [], "kwargs": {}})

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "failed"

    assert "no_such_workflow" in store.get_workflow(wf_id)["error"]


def test_two_workflows_cannot_share_a_name():
    @workflow(name="taken_name")
    def first():
        pass

    with pytest.raises(ValueError, match="taken_name"):
        @workflow(name="taken_name")
        def second():
            pass
