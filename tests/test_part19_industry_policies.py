"""Part 19: two policies taken from industry practice, for comparison with the adaptive one."""
import pytest

from durable.adaptive import Estimator
from durable.strategies import Budget, CompletedStep, EveryT, make_strategy
from experiments.common import strategy_label


def steps(*seconds):
    return [CompletedStep(i + 1, "s", None, s, True) for i, s in enumerate(seconds)]


def test_every_t_saves_once_enough_seconds_of_work_are_unsaved():
    strategy = EveryT(1.0)
    assert not strategy.should_save(steps(0.4, 0.4))
    assert strategy.should_save(steps(0.4, 0.4, 0.4))
    assert strategy.should_save(steps(5.0))          # one long step is enough


def test_budget_interval_is_save_cost_over_the_permitted_overhead():
    estimator = Estimator(default_save_cost=0.005)
    strategy = Budget(0.05, estimator)
    assert strategy.target_interval() == pytest.approx(0.1)
    assert not strategy.should_save(steps(0.05))
    assert strategy.should_save(steps(0.05, 0.05))


def test_budget_follows_the_measured_save_cost_and_ignores_failures():
    estimator = Estimator(default_save_cost=0.005)
    strategy = Budget(0.05, estimator)
    before = strategy.target_interval()
    for _ in range(50):
        estimator.observe_save(0.1)                  # saves became expensive
    assert strategy.target_interval() > 10 * before
    assert strategy.target_interval() == pytest.approx(0.1 / 0.05, rel=0.05)


def test_make_strategy_builds_both_and_rejects_nonsense():
    assert isinstance(make_strategy("every_t:2.5"), EveryT)
    assert make_strategy("every_t:2.5").seconds == 2.5
    assert isinstance(make_strategy("budget:0.035", Estimator()), Budget)
    for bad in ("every_t:x", "budget:", "budget:2", "every_t:0"):
        with pytest.raises(ValueError):
            make_strategy(bad)


def test_labels():
    assert strategy_label("every_t:1") == "every 1 s"
    assert strategy_label("budget:0.05") == "5% budget"
