"""Part 3: leases decide who may run a workflow, and for how long."""
from collections import Counter

import psycopg
import pytest

from durable import step, workflow
from durable.executor import run_claim, submit_workflow


def test_a_live_lease_blocks_other_workers(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    store.claim("worker-a", lease_seconds=10)

    clock.advance(9)

    assert store.claim("worker-b", lease_seconds=10) is None


def test_an_expired_lease_can_be_taken_over(make_store, clock):
    store = make_store(clock)
    wf_id = store.submit("job", {})
    store.claim("worker-a", lease_seconds=10)

    clock.advance(11)
    claim = store.claim("worker-b", lease_seconds=10)

    assert claim.workflow_id == wf_id
    assert store.get_workflow(wf_id)["owner"] == "worker-b"


def test_every_claim_raises_the_epoch(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})

    first = store.claim("worker-a", lease_seconds=10)
    clock.advance(11)
    second = store.claim("worker-b", lease_seconds=10)

    assert (first.epoch, second.epoch) == (1, 2)


def test_renewing_keeps_the_lease_alive(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    claim = store.claim("worker-a", lease_seconds=10)

    clock.advance(8)
    assert store.renew_lease(claim.workflow_id, claim.epoch, lease_seconds=10) is True
    clock.advance(8)  # 16 s after the claim, but only 8 s after the renewal

    assert store.claim("worker-b", lease_seconds=10) is None


def test_a_renewed_lease_still_expires_later(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    claim = store.claim("worker-a", lease_seconds=10)
    clock.advance(8)
    store.renew_lease(claim.workflow_id, claim.epoch, lease_seconds=10)

    clock.advance(11)

    assert store.claim("worker-b", lease_seconds=10) is not None


def test_a_worker_skips_a_workflow_another_worker_is_claiming(make_store, dsn):
    """Two workers asking at the same moment must get different workflows, without waiting."""
    store = make_store()
    first = store.submit("job", {"n": 1})
    second = store.submit("job", {"n": 2})

    # Another connection is halfway through claiming the first workflow.
    with psycopg.connect(dsn) as other:
        other.execute("SELECT id FROM workflows WHERE id = %s FOR UPDATE", (first,))
        other.execute("SET lock_timeout = '2s'")
        store._conn.execute("SET lock_timeout = '2s'")  # fail fast instead of hanging if this regresses

        claim = store.claim("worker-b", lease_seconds=10)

    assert claim.workflow_id == second


calls = Counter()
crash_in_second_step = False


class Crash(BaseException):
    pass


@step
def first_step():
    calls["first"] += 1
    return "one"


@step
def second_step():
    calls["second"] += 1
    if crash_in_second_step:
        raise Crash()
    return "two"


@workflow
def two_steps():
    return [first_step(), second_step()]


def test_another_worker_finishes_a_crashed_workflow_without_repeating_steps(make_store, clock):
    global crash_in_second_step
    calls.clear()
    store_a, store_b = make_store(clock), make_store(clock)
    wf_id = submit_workflow(store_a, two_steps)

    crash_in_second_step = True
    with pytest.raises(Crash):
        run_claim(store_a, store_a.claim("worker-a", lease_seconds=10))

    crash_in_second_step = False
    assert store_b.claim("worker-b", lease_seconds=10) is None  # too early: A's lease is still live
    clock.advance(11)
    assert run_claim(store_b, store_b.claim("worker-b", lease_seconds=10)) == "completed"

    assert calls == {"first": 1, "second": 2}
    assert store_b.get_workflow(wf_id)["result"] == ["one", "two"]
