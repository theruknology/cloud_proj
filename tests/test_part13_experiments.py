"""Part 13: the helpers the experiment scripts share. The scripts themselves are run, not unit tested."""
import json

import pytest

from durable.bench import RunConfig, compose_environment
from experiments import q1_overhead, q2_interval, q3_fencing, q4_lease, q5_robustness, q6_shift, q7_failures, q8_ablation, q9_baseline
from experiments.common import aggregate, load_results, metric, predicted_best_k, run_grid


def result(strategy, seed, throughput):
    return {"config": {"strategy": strategy, "seed": seed}, "metrics": {"throughput_per_second": throughput, "run_seconds": {"mean": 1.0}}}


def test_metric_follows_a_dotted_path():
    assert metric(result("restart", 1, 5.0), "throughput_per_second") == 5.0
    assert metric(result("restart", 1, 5.0), "run_seconds.mean") == 1.0


def test_aggregate_averages_repetitions_of_the_same_configuration():
    results = [result("restart", 1, 10.0), result("restart", 2, 14.0), result("every_step", 1, 6.0)]

    table = aggregate(results, by=lambda r: r["config"]["strategy"], value="throughput_per_second")

    assert table["restart"]["mean"] == 12.0
    assert table["restart"]["std"] == pytest.approx(2.828, rel=1e-3)   # sample standard deviation
    assert table["restart"]["n"] == 2
    assert table["every_step"] == {"mean": 6.0, "std": 0.0, "n": 1}


def test_aggregate_skips_runs_where_the_metric_is_missing():
    results = [result("restart", 1, None), result("restart", 2, 14.0)]

    assert aggregate(results, by=lambda r: r["config"]["strategy"], value="throughput_per_second")["restart"]["n"] == 1


def test_predicted_best_k_is_youngs_interval_in_steps():
    """Save 5 ms, a failure per workflow every 60 s, steps of 0.05 s: 0.77 s between saves is about 15 steps."""
    assert predicted_best_k(save_cost=0.005, mtbf=60, step_seconds=0.05) == pytest.approx(15.5, rel=0.01)


class FakeBench:
    def __init__(self):
        self.ran = []

    def run(self, config, out_dir):
        self.ran.append((config.name, config.seed))
        out = {"run_id": f"{config.name}-seed{config.seed}-1", "config": {"name": config.name, "seed": config.seed}, "metrics": {}}
        (out_dir / f"{out['run_id']}.json").write_text(json.dumps(out))
        return out


def test_grid_runs_every_configuration_once_per_seed(tmp_path):
    bench = FakeBench()
    configs = [RunConfig(name="a", workflow="chain", count=1), RunConfig(name="b", workflow="chain", count=1)]

    results = run_grid(bench, configs, tmp_path, reps=2)

    assert bench.ran == [("a", 1), ("b", 1), ("a", 2), ("b", 2)]
    assert len(results) == 4


def test_grid_does_not_repeat_runs_that_are_already_on_disk(tmp_path):
    configs = [RunConfig(name="a", workflow="chain", count=1)]
    run_grid(FakeBench(), configs, tmp_path, reps=2)

    again = FakeBench()
    results = run_grid(again, configs, tmp_path, reps=3)  # an interrupted experiment, picked up again

    assert again.ran == [("a", 3)]
    assert len(results) == 3
    assert len(load_results(tmp_path)) == 3


def test_database_commit_mode_is_part_of_the_configuration():
    on = compose_environment(RunConfig(name="x", workflow="chain", count=1), "x", 1, 2, "/t")
    off = compose_environment(RunConfig(name="x", workflow="chain", count=1, sync_commit=False), "x", 1, 2, "/t")

    assert (on["SYNC_COMMIT"], off["SYNC_COMMIT"]) == ("on", "off")


@pytest.mark.parametrize("experiment", [q1_overhead, q2_interval, q3_fencing, q4_lease, q5_robustness, q6_shift, q7_failures, q8_ablation, q9_baseline])
def test_each_experiment_defines_a_quick_and_a_full_grid(experiment):
    quick, full = experiment.configs(quick=True), experiment.configs(quick=False)

    assert 0 < len(quick) <= len(full)
    assert sum(c.count for c in quick) < sum(c.count for c in full)  # the quick grid is the smaller job
    assert len({c.name for c in full}) == len(full)  # names are unique, so results never overwrite each other
