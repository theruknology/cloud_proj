"""Part 14: what the wider study needs from the runtime: policy variants, an oracle, changing failure rates."""
import random

import pytest

from durable.adaptive import Adaptive, Estimator
from durable.bench import RunConfig, compose_environment
from durable.chaos import build_timeline
from durable.metrics import compute_metrics
from durable.strategies import CompletedStep, make_strategy


def done(step_no, seconds):
    return CompletedStep(step_no, "s", None, seconds, True)


def estimator(takeovers=0, running_seconds=0.0, **kwargs):
    return Estimator(failure_stats=lambda window: (takeovers, running_seconds), **kwargs)


def test_every_variant_can_be_made_by_name_and_keeps_its_name():
    for name in ("adaptive", "adaptive_nolook", "adaptive_nofail", "adaptive_nocost", "oracle:12.5"):
        strategy = make_strategy(name, Estimator(), "chain")
        assert isinstance(strategy, Adaptive)
        assert strategy.name == name


def test_the_oracle_uses_the_failure_gap_it_is_told_not_the_estimate():
    calm = estimator(takeovers=0, running_seconds=1000)   # the estimate says failures are rare
    oracle = make_strategy("oracle:2", calm, "chain")
    full = make_strategy("adaptive", calm, "chain")

    assert oracle.target_interval() < full.target_interval()
    assert oracle.target_interval() == pytest.approx((2 * 0.005 * 2) ** 0.5)


def test_without_failure_measurements_the_policy_does_not_react_to_a_storm():
    storm = estimator(takeovers=50, running_seconds=100)
    blind = make_strategy("adaptive_nofail", storm, "chain")
    full = make_strategy("adaptive", storm, "chain")

    assert full.target_interval() < blind.target_interval()
    assert blind.target_interval() == pytest.approx((2 * 0.005 * 120) ** 0.5)


def test_without_cost_measurements_an_expensive_save_does_not_stretch_the_interval():
    e = estimator()
    for _ in range(50):
        e.observe_save(0.5)   # saving has become very slow
    assert make_strategy("adaptive", e, "chain").target_interval() > make_strategy("adaptive_nocost", e, "chain").target_interval()


def test_without_lookahead_a_long_next_step_does_not_trigger_a_save():
    e = estimator()
    e.observe_step("chain", 2, 60.0)   # step 2 is known to be very long
    pending = [done(1, 0.01)]

    assert make_strategy("adaptive", e, "chain").should_save(pending) is True
    assert make_strategy("adaptive_nolook", e, "chain").should_save(pending) is False


def test_a_schedule_puts_failures_only_in_the_phases_that_have_a_rate():
    events = build_timeline(random.Random(1), 300, [(100, None), (200, 2.0), (None, None)], ["a", "b", "c"], "crash", downtime=1)
    kills = [e.at for e in events if e.command[0] == "kill"]

    assert len(kills) > 20
    assert all(100 <= at <= 200 for at in kills)


def test_a_schedule_can_change_the_rate_between_phases():
    events = build_timeline(random.Random(3), 2000, [(1000, 100.0), (None, 5.0)], ["a", "b", "c"], "crash", downtime=0.1)
    kills = [e.at for e in events if e.command[0] == "kill"]
    early, late = [k for k in kills if k < 1000], [k for k in kills if k >= 1000]

    assert len(late) > 5 * len(early)


def test_a_steady_rate_still_gives_the_same_timeline_for_the_same_seed():
    one = build_timeline(random.Random(7), 100, 5.0, ["a", "b"], "crash")
    two = build_timeline(random.Random(7), 100, 5.0, ["a", "b"], "crash")
    assert one == two and one


def test_the_adaptive_window_reaches_the_workers():
    env = compose_environment(RunConfig(name="x", workflow="chain", count=1, adaptive_window=15), "x", 1, 2, "/t")
    assert env["ADAPTIVE_WINDOW"] == "15"


def test_run_times_keep_every_value_and_a_95th_percentile():
    workflows = [{"id": f"w{i}", "status": "completed", "epoch": 1, "created_at": 0.0, "finished_at": float(i + 1)} for i in range(20)]
    trace = [{"t": 0.0, "event": "attempt_start", "wf": f"w{i}", "epoch": 1} for i in range(20)]

    run = compute_metrics(workflows, trace)["run_seconds"]

    assert run["values"] == [float(i + 1) for i in range(20)]
    assert run["p95"] == 19.0
