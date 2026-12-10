"""Part 6: a recovery strategy decides when finished steps are saved to the journal."""
from collections import Counter

import pytest

from durable import step, workflow
from durable.errors import FencedError
from durable.executor import run_claim, submit_workflow
from durable.strategies import EveryK, EveryStep, Restart, make_strategy


class Crash(BaseException):
    pass


calls = Counter()
crash_at = None


@pytest.fixture(autouse=True)
def reset():
    global crash_at
    calls.clear()
    crash_at = None


def make_step(n, idempotent=True):
    @step(name=f"s{n}", idempotent=idempotent)
    def numbered_step():
        calls[n] += 1
        if crash_at == n:
            raise Crash()
        return n

    return numbered_step


s1, s2, s3, s4, s5 = (make_step(n) for n in range(1, 6))
charge = make_step(2, idempotent=False)


@workflow
def five_steps():
    return [s1(), s2(), s3(), s4(), s5()]


@workflow
def side_effect_second():
    return [s1(), charge(), s3(), s4()]


def run_until_crash(store, workflow_fn, strategy, crash_step):
    """Run the workflow under a strategy, crashing inside the given step. Returns id and claim."""
    global crash_at
    wf_id = submit_workflow(store, workflow_fn, strategy=strategy)
    claim = store.claim("worker-a", lease_seconds=10)
    crash_at = crash_step
    with pytest.raises(Crash):
        run_claim(store, claim)
    crash_at = None
    return wf_id, claim


# -- choosing a strategy -----------------------------------------------------

def test_strategy_names():
    assert isinstance(make_strategy("every_step"), EveryStep)
    assert isinstance(make_strategy("restart"), Restart)
    assert make_strategy("every_k:3").k == 3


@pytest.mark.parametrize("bad", ["", "sometimes", "every_k", "every_k:0", "every_k:x"])
def test_unknown_strategy_names_are_rejected(bad):
    with pytest.raises(ValueError):
        make_strategy(bad)


def test_default_strategy_is_every_step(store):
    wf_id = submit_workflow(store, five_steps)
    assert store.get_workflow(wf_id)["strategy"] == "every_step"
    assert store.claim("worker-a", lease_seconds=10).strategy == "every_step"


def test_chosen_strategy_travels_with_the_workflow(store):
    submit_workflow(store, five_steps, strategy="every_k:3")
    assert store.claim("worker-a", lease_seconds=10).strategy == "every_k:3"


def test_a_bad_strategy_is_rejected_when_submitting(store):
    with pytest.raises(ValueError):
        submit_workflow(store, five_steps, strategy="sometimes")


# -- every step --------------------------------------------------------------

def test_every_step_saves_each_step_as_it_finishes(store):
    wf_id, _ = run_until_crash(store, five_steps, "every_step", crash_step=4)
    assert sorted(store.load_journal(wf_id)) == [1, 2, 3]


# -- restart -----------------------------------------------------------------

def test_restart_saves_nothing(store):
    wf_id, _ = run_until_crash(store, five_steps, "restart", crash_step=4)
    assert store.load_journal(wf_id) == {}


def test_restart_redoes_everything_after_a_crash(store):
    wf_id, claim = run_until_crash(store, five_steps, "restart", crash_step=4)

    assert run_claim(store, claim) == "completed"

    assert calls == {1: 2, 2: 2, 3: 2, 4: 2, 5: 1}
    assert store.get_workflow(wf_id)["result"] == [1, 2, 3, 4, 5]


def test_restart_still_saves_a_step_with_side_effects(store):
    """The side-effect step is saved at once, together with everything before it."""
    wf_id, claim = run_until_crash(store, side_effect_second, "restart", crash_step=4)

    assert sorted(store.load_journal(wf_id)) == [1, 2]

    assert run_claim(store, claim) == "completed"
    assert calls == {1: 1, 2: 1, 3: 2, 4: 2}  # the charge happened once


def test_a_workflow_can_complete_with_nothing_in_its_journal(store):
    wf_id = submit_workflow(store, five_steps, strategy="restart")

    assert run_claim(store, store.claim("worker-a", lease_seconds=10)) == "completed"

    assert store.get_workflow(wf_id)["result"] == [1, 2, 3, 4, 5]
    assert store.load_journal(wf_id) == {}


# -- every k steps -----------------------------------------------------------

def test_every_k_saves_in_groups_of_k(store):
    wf_id, _ = run_until_crash(store, five_steps, "every_k:2", crash_step=5)
    assert sorted(store.load_journal(wf_id)) == [1, 2, 3, 4]


def test_every_k_loses_only_the_steps_since_the_last_save(store):
    wf_id, claim = run_until_crash(store, five_steps, "every_k:2", crash_step=4)
    assert sorted(store.load_journal(wf_id)) == [1, 2]

    assert run_claim(store, claim) == "completed"

    assert calls == {1: 1, 2: 1, 3: 2, 4: 2, 5: 1}


def test_every_k_writes_each_group_in_one_go(store, monkeypatch):
    writes = []
    real = store.append_journal_many
    monkeypatch.setattr(store, "append_journal_many", lambda wf, epoch, entries: (writes.append(len(entries)), real(wf, epoch, entries)))
    submit_workflow(store, five_steps, strategy="every_k:2")

    run_claim(store, store.claim("worker-a", lease_seconds=10))

    assert writes == [2, 2]  # steps 1-2, steps 3-4; step 5 is never written because the workflow completed


def test_a_side_effect_step_resets_the_count(store):
    """With k=3: step 2 has a side effect so 1-2 are saved at once; then 3-4 are only two steps, not yet saved."""
    wf_id, _ = run_until_crash(store, side_effect_second, "every_k:3", crash_step=4)
    assert sorted(store.load_journal(wf_id)) == [1, 2]


# -- saving a group ----------------------------------------------------------

def test_a_group_is_saved_all_or_nothing(store):
    wf_id = store.submit("job", {})
    claim = store.claim("worker-a", lease_seconds=10)
    store.append_journal(wf_id, claim.epoch, 2, "already_there", None)

    with pytest.raises(Exception):  # step 2 collides, so step 1 must not be left behind
        store.append_journal_many(wf_id, claim.epoch, [(1, "s1", 1), (2, "s2", 2)])

    assert sorted(store.load_journal(wf_id)) == [2]


def test_a_group_from_an_old_epoch_is_rejected(make_store, clock):
    store = make_store(clock)
    wf_id = store.submit("job", {})
    old = store.claim("worker-a", lease_seconds=10)
    clock.advance(11)
    store.claim("worker-b", lease_seconds=10)

    with pytest.raises(FencedError):
        store.append_journal_many(wf_id, old.epoch, [(1, "s1", 1), (2, "s2", 2)])

    assert store.load_journal(wf_id) == {}
