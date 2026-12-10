"""Part 8: failing steps are retried; when a workflow fails for good, finished steps are undone."""
from collections import Counter

import pytest

from durable import current_step_key, step, workflow
from durable.errors import StepFailedError
from durable.executor import run_claim, submit_workflow


class Crash(BaseException):
    pass


calls = Counter()
keys = []
undone = []          # compensations that ran, in order, with the result they were given
sleeps = []          # backoff waits the runtime asked for
failures_left = 0    # how many more times `flaky` fails
crash_in = None      # name of a step or compensation that should crash once
compensation_broken = False


@pytest.fixture(autouse=True)
def reset(monkeypatch):
    global failures_left, crash_in, compensation_broken
    calls.clear()
    keys.clear()
    undone.clear()
    sleeps.clear()
    failures_left = 0
    crash_in = None
    compensation_broken = False
    monkeypatch.setattr("durable.executor._sleep", sleeps.append)  # record waits instead of sleeping


def maybe_crash(name):
    global crash_in
    if crash_in == name:
        crash_in = None
        raise Crash()


# -- retries -----------------------------------------------------------------

def fail_while_failures_left(name):
    global failures_left
    calls[name] += 1
    keys.append(current_step_key())
    if failures_left > 0:
        failures_left -= 1
        raise ConnectionError("service unavailable")
    return "ok"


@step(retries=2, backoff_seconds=0.1)
def flaky():
    return fail_while_failures_left("flaky")


@step
def no_retries():
    return fail_while_failures_left("no_retries")


@step
def after():
    calls["after"] += 1
    maybe_crash("after")
    return "after"


@workflow
def flaky_job():
    return flaky()


@workflow
def impatient_job():
    return no_retries()


@workflow
def tolerant_job():
    """Carries on down a different path when the flaky step fails for good."""
    try:
        first = flaky()
    except StepFailedError:
        first = "gave up"
    return [first, after()]


def run(store, workflow_fn, *args, **kwargs):
    wf_id = submit_workflow(store, workflow_fn, *args, **kwargs)
    claim = store.claim("worker-a", lease_seconds=10)
    return wf_id, claim, run_claim(store, claim)


def test_a_step_is_retried_until_it_succeeds(store):
    global failures_left
    failures_left = 2

    wf_id, _, outcome = run(store, flaky_job)

    assert outcome == "completed"
    assert calls["flaky"] == 3
    assert store.get_workflow(wf_id)["result"] == "ok"


def test_the_wait_between_retries_doubles(store):
    global failures_left
    failures_left = 2

    run(store, flaky_job)

    assert sleeps == [0.1, 0.2]


def test_every_retry_uses_the_same_idempotency_key(store):
    global failures_left
    failures_left = 2

    wf_id, _, _ = run(store, flaky_job)

    assert keys == [f"{wf_id}:1"] * 3


def test_when_retries_run_out_the_workflow_fails(store):
    global failures_left
    failures_left = 99

    wf_id, _, outcome = run(store, flaky_job)

    assert outcome == "failed"
    assert calls["flaky"] == 3  # the first try plus 2 retries
    error = store.get_workflow(wf_id)["error"]
    assert "flaky" in error and "service unavailable" in error


def test_steps_are_not_retried_unless_asked(store):
    global failures_left
    failures_left = 1

    _, _, outcome = run(store, impatient_job)

    assert outcome == "failed"
    assert calls["no_retries"] == 1


def test_a_failed_step_is_remembered_and_not_tried_again_on_replay(store):
    """Otherwise a replay could take a different path from the first run."""
    global failures_left, crash_in
    failures_left = 99
    crash_in = "after"
    wf_id = submit_workflow(store, tolerant_job)
    claim = store.claim("worker-a", lease_seconds=10)
    with pytest.raises(Crash):
        run_claim(store, claim)
    assert calls["flaky"] == 3

    failures_left = 0  # the service is healthy again, but the decision was already made
    assert run_claim(store, claim) == "completed"

    assert calls["flaky"] == 3
    assert store.get_workflow(wf_id)["result"] == ["gave up", "after"]


# -- compensations -----------------------------------------------------------

def refund(receipt):
    maybe_crash("refund")
    undone.append(("refund", receipt))
    keys.append(current_step_key())


def release(reservation):
    maybe_crash("release")
    if compensation_broken:
        raise RuntimeError("stock service is down")
    undone.append(("release", reservation))


@step(idempotent=False, compensation=refund)
def charge(amount):
    calls["charge"] += 1
    return f"receipt-{amount}"


@step(compensation=release)
def reserve(item):
    calls["reserve"] += 1
    return f"reservation-{item}"


@step
def check_address(address):
    calls["check_address"] += 1
    return address


@step
def ship(address):
    calls["ship"] += 1
    if address == "nowhere":
        raise ValueError("cannot ship there")
    return "tracking-1"


@workflow
def order(item, amount, address):
    charge(amount)
    reserve(item)
    check_address(address)
    return ship(address)


def test_a_successful_workflow_undoes_nothing(store):
    _, _, outcome = run(store, order, "book", 30, "home")

    assert outcome == "completed"
    assert undone == []


def test_a_failed_workflow_undoes_finished_steps_newest_first(store):
    wf_id, _, outcome = run(store, order, "book", 30, "nowhere")

    assert outcome == "failed"
    assert undone == [("release", "reservation-book"), ("refund", "receipt-30")]
    assert "cannot ship there" in store.get_workflow(wf_id)["error"]


def test_compensations_are_recorded_in_the_journal(store):
    wf_id, _, _ = run(store, order, "book", 30, "nowhere")

    names = [entry.step_name for _, entry in sorted(store.load_journal(wf_id).items())]
    assert names == ["charge", "reserve", "check_address", "ship", "compensate:reserve", "compensate:charge"]


def test_a_compensation_has_its_own_idempotency_key(store):
    wf_id, _, _ = run(store, order, "book", 30, "nowhere")

    assert keys == [f"{wf_id}:6"]  # the refund is step 6, not the charge's step 1


def test_a_crash_during_compensation_does_not_repeat_finished_compensations(store):
    global crash_in
    crash_in = "refund"  # the release goes through, then the process dies inside the refund
    wf_id = submit_workflow(store, order, "book", 30, "nowhere")
    claim = store.claim("worker-a", lease_seconds=10)
    with pytest.raises(Crash):
        run_claim(store, claim)
    assert undone == [("release", "reservation-book")]

    assert run_claim(store, claim) == "failed"

    assert undone == [("release", "reservation-book"), ("refund", "receipt-30")]
    assert calls == {"charge": 1, "reserve": 1, "check_address": 1, "ship": 1}


def test_a_broken_compensation_does_not_stop_the_others(store):
    global compensation_broken
    compensation_broken = True

    wf_id, _, outcome = run(store, order, "book", 30, "nowhere")

    assert outcome == "failed"
    assert undone == [("refund", "receipt-30")]
    error = store.get_workflow(wf_id)["error"]
    assert "cannot ship there" in error
    assert "compensate:reserve" in error and "stock service is down" in error
