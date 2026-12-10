"""Part 12: the adaptive policy decides when to save from what it has measured."""
import math
import time

import pytest

from durable import step, workflow
from durable.adaptive import Adaptive, Estimator, optimal_interval
from durable.executor import run_claim, submit_workflow
from durable.strategies import CompletedStep, make_strategy
from durable.worker import Worker


def done(step_no, seconds, idempotent=True):
    return CompletedStep(step_no, "s", None, seconds, idempotent)


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def estimator(mtbf=60.0, save_cost=0.005, **options):
    """An estimator pinned to a known failure rate and save cost."""
    e = Estimator(prior_mtbf=mtbf, default_save_cost=save_cost, **options)
    return e


# -- the formula -------------------------------------------------------------

def test_optimal_interval_is_youngs_formula():
    assert optimal_interval(save_cost=0.005, mtbf=60) == pytest.approx(math.sqrt(2 * 0.005 * 60))


# -- what the estimator learns -----------------------------------------------

def test_save_cost_starts_at_the_default_and_follows_what_is_measured():
    e = Estimator(default_save_cost=0.005)
    assert e.save_cost() == 0.005

    for _ in range(50):
        e.observe_save(0.020)

    assert e.save_cost() == pytest.approx(0.020, rel=0.01)


def test_one_slow_save_does_not_swing_the_estimate():
    e = Estimator(default_save_cost=0.005)
    e.observe_save(1.0)
    assert e.save_cost() < 0.3


def test_step_durations_are_learned_per_workflow_and_position():
    e = Estimator()
    e.observe_step("report", 1, 0.1)
    e.observe_step("report", 2, 5.0)
    e.observe_step("other", 2, 0.3)

    assert e.expected_step_seconds("report", 1) == pytest.approx(0.1)
    assert e.expected_step_seconds("report", 2) == pytest.approx(5.0)
    assert e.expected_step_seconds("other", 2) == pytest.approx(0.3)


def test_an_unseen_step_is_assumed_to_be_average():
    e = Estimator()
    assert e.expected_step_seconds("report", 1) == 0.0  # nothing known yet
    e.observe_step("report", 1, 1.0)
    e.observe_step("report", 2, 3.0)

    assert e.expected_step_seconds("report", 9) == pytest.approx(2.0)


def test_with_no_failure_data_the_prior_is_used():
    assert Estimator(prior_mtbf=120).mtbf() == 120


def test_mtbf_is_running_time_over_failures_seen():
    """6 takeovers in 360 workflow-seconds of running, plus the prior's share."""
    e = Estimator(failure_stats=lambda window: (6, 360.0), prior_mtbf=120)

    assert e.mtbf() == pytest.approx((360 + 120) / (6 + 1))


def test_more_failures_mean_a_shorter_mtbf():
    calm = Estimator(failure_stats=lambda window: (1, 300.0))
    stormy = Estimator(failure_stats=lambda window: (30, 300.0))

    assert stormy.mtbf() < calm.mtbf()


def test_failure_rate_is_rechecked_only_every_few_seconds():
    clock = FakeClock()
    answers = [(0, 100.0), (50, 100.0)]
    asked = []

    def stats(window):
        asked.append(clock.now)
        return answers[min(len(asked) - 1, 1)]

    e = Estimator(failure_stats=stats, refresh=2.0, clock=clock)
    first = e.mtbf()
    clock.now = 1.0
    assert e.mtbf() == first and len(asked) == 1   # still using the cached answer
    clock.now = 2.5
    assert e.mtbf() < first and len(asked) == 2    # refreshed: the failure rate went up


# -- the decision ------------------------------------------------------------
# With a 5 ms save and a failure every 60 s, the best interval is about 0.77 s of unsaved work.

def test_cheap_steps_are_allowed_to_pile_up():
    policy = Adaptive(estimator(), "job")
    assert policy.should_save([done(1, 0.1), done(2, 0.1)]) is False


def test_enough_unsaved_work_triggers_a_save():
    policy = Adaptive(estimator(), "job")
    assert policy.should_save([done(n, 0.1) for n in range(1, 9)]) is True  # 0.8 s unsaved


def test_an_expensive_step_is_saved_as_soon_as_it_finishes():
    policy = Adaptive(estimator(), "job")
    assert policy.should_save([done(1, 5.0)]) is True


def test_progress_is_saved_before_a_step_known_to_be_expensive():
    e = estimator()
    e.observe_step("job", 3, 5.0)  # learned earlier: step 3 is the long one
    policy = Adaptive(e, "job")

    assert policy.should_save([done(1, 0.1), done(2, 0.1)]) is True


def test_a_higher_failure_rate_saves_sooner():
    pending = [done(1, 0.1), done(2, 0.1)]
    assert Adaptive(estimator(mtbf=600), "job").should_save(pending) is False
    assert Adaptive(estimator(mtbf=1), "job").should_save(pending) is True


def test_costlier_saves_are_made_less_often():
    pending = [done(n, 0.1) for n in range(1, 9)]
    assert Adaptive(estimator(save_cost=0.005), "job").should_save(pending) is True
    assert Adaptive(estimator(save_cost=0.5), "job").should_save(pending) is False


# -- failures as the database sees them ----------------------------------------

def test_a_first_claim_is_not_a_failure(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    store.claim("worker-a", lease_seconds=10)
    clock.advance(30)

    assert store.failure_stats(window_seconds=60) == (0, 30.0)  # no takeovers; one workflow has run for 30 s


def test_a_takeover_is_counted_as_a_failure(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    store.claim("worker-a", lease_seconds=10)
    clock.advance(11)
    store.claim("worker-b", lease_seconds=10)

    assert store.failure_stats(window_seconds=60) == (1, 11.0)


def test_running_time_adds_up_across_workflows_and_stops_when_they_finish(make_store, clock):
    store = make_store(clock)
    store.submit("job", {}, workflow_id="a")
    store.submit("job", {}, workflow_id="b")
    a = store.claim("worker-a", lease_seconds=100)
    store.claim("worker-b", lease_seconds=100)
    clock.advance(10)
    store.complete("a", a.epoch, None)   # a ran for 10 s
    clock.advance(5)                     # b has run for 15 s

    assert store.failure_stats(window_seconds=60) == (0, 25.0)


def test_old_failures_drop_out_of_the_window(make_store, clock):
    store = make_store(clock)
    store.submit("job", {})
    store.claim("worker-a", lease_seconds=10)
    clock.advance(11)
    store.claim("worker-b", lease_seconds=1000)

    clock.advance(120)

    assert store.failure_stats(window_seconds=60) == (0, 60.0)  # only the last 60 s count


# -- wired into the runtime ----------------------------------------------------

class Crash(BaseException):
    pass


crash_at = None


def make_step(n, idempotent=True):
    @step(name=f"adaptive_s{n}", idempotent=idempotent)
    def numbered():
        if crash_at == n:
            raise Crash()
        time.sleep(0.01)
        return n

    return numbered


a1, a2, a3, a4 = (make_step(n) for n in range(1, 5))
a_charge = make_step(2, idempotent=False)


@workflow
def adaptive_four():
    return [a1(), a2(), a3(), a4()]


@workflow
def adaptive_with_charge():
    return [a1(), a_charge(), a3(), a4()]


def journal_at_crash(store, workflow_fn, est):
    global crash_at
    wf_id = submit_workflow(store, workflow_fn, strategy="adaptive")
    claim = store.claim("worker-a", lease_seconds=10)
    crash_at = 4
    try:
        with pytest.raises(Crash):
            run_claim(store, claim, estimator=est)
    finally:
        crash_at = None
    return sorted(store.load_journal(wf_id))


def test_adaptive_is_a_strategy_name():
    assert make_strategy("adaptive").name == "adaptive"


def test_when_failures_are_rare_cheap_steps_are_not_saved(store):
    assert journal_at_crash(store, adaptive_four, estimator(mtbf=1e9)) == []


def test_when_failures_are_constant_every_step_is_saved(store):
    assert journal_at_crash(store, adaptive_four, estimator(mtbf=1e-6)) == [1, 2, 3]


def test_adaptive_still_saves_side_effects_at_once(store):
    assert journal_at_crash(store, adaptive_with_charge, estimator(mtbf=1e9)) == [1, 2]


def test_running_a_workflow_teaches_the_estimator(store):
    est = estimator(mtbf=1e-6)
    submit_workflow(store, adaptive_four, strategy="adaptive")

    run_claim(store, store.claim("worker-a", lease_seconds=10), estimator=est)

    assert est.expected_step_seconds("adaptive_four", 1) >= 0.01  # the step sleeps 10 ms
    assert est.save_cost() != 0.005                               # real saves were measured


def test_a_worker_estimates_failures_from_the_database(store, dsn):
    store.submit("job", {})
    store.claim("worker-x", lease_seconds=0.01)
    time.sleep(0.05)
    store.claim("worker-y", lease_seconds=60)  # one takeover on record, one workflow running

    worker = Worker(dsn, "worker-a")
    try:
        e = worker.estimator
        takeovers, running_seconds = store.failure_stats(e.window)
        assert takeovers == 1
        assert e.mtbf() == pytest.approx((running_seconds + e.prior_mtbf) / (1 + 1), rel=0.05)
    finally:
        worker.close()
