"""Part 15: the simulator. It must agree with arithmetic where arithmetic is possible."""
import pytest

from sim.simulator import SimConfig, Timing, simulate

FREE = Timing(step_overhead=0, save_base=0, save_per_step=0, claim=0, replay_per_step=0, finish=0, restart=0, poll=0.1)


def test_with_no_failures_and_no_costs_a_workflow_takes_exactly_its_work():
    out = simulate(SimConfig(durations=[0.5] * 10, count=3, strategy="restart", workers=3, timing=FREE))

    assert out["completed"] == 3
    assert out["run_seconds"]["mean"] == pytest.approx(5.0)
    assert out["saves"] == 0


def test_each_save_adds_its_cost():
    timing = Timing(step_overhead=0, save_base=0.1, save_per_step=0, claim=0, replay_per_step=0, finish=0, restart=0)
    every = simulate(SimConfig(durations=[0.5] * 10, count=1, strategy="every_k:1", workers=1, timing=timing))
    fifth = simulate(SimConfig(durations=[0.5] * 10, count=1, strategy="every_k:5", workers=1, timing=timing))

    assert (every["saves"], fifth["saves"]) == (10, 2)
    assert every["run_seconds"]["mean"] == pytest.approx(5.0 + 10 * 0.1)
    assert fifth["run_seconds"]["mean"] == pytest.approx(5.0 + 2 * 0.1)


def test_workers_share_the_queue():
    out = simulate(SimConfig(durations=[1.0] * 2, count=6, strategy="restart", workers=3, timing=FREE))
    assert out["makespan_seconds"] == pytest.approx(4.0)   # six workflows of 2 s on three workers


def test_a_killed_workflow_is_taken_over_and_finishes():
    out = simulate(SimConfig(durations=[0.1] * 100, count=6, strategy="every_k:1", workers=3, mtbf=3.0, seed=2))

    assert out["completed"] == 6
    assert out["takeovers"] > 0
    assert out["run_seconds"]["mean"] > 10.0


def test_never_saving_loses_more_to_failures_than_saving_every_step():
    def mean(strategy):
        runs = [simulate(SimConfig(durations=[0.05] * 200, count=15, strategy=strategy, mtbf=4.0, seed=s)) for s in range(1, 11)]
        return sum(r["run_seconds"]["mean"] for r in runs) / len(runs)

    assert mean("restart") > mean("every_k:1") * 1.2


def test_the_same_seed_gives_the_same_run():
    config = dict(durations=[0.05] * 100, count=9, strategy="adaptive", mtbf=4.0, seed=5)
    assert simulate(SimConfig(**config)) == simulate(SimConfig(**config))


def test_the_adaptive_policy_saves_more_often_when_failures_are_frequent():
    calm = simulate(SimConfig(durations=[0.05] * 400, count=9, strategy="adaptive", mtbf=None))
    storm = simulate(SimConfig(durations=[0.05] * 400, count=9, strategy="adaptive", mtbf=2.0))
    assert storm["saves"] > calm["saves"]
