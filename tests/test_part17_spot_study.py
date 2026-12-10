"""Part 17: the closed-form cost model used at real cloud failure rates."""
import math

import pytest

from experiments.spot_study import mtbf_from_monthly, overhead, young


def test_a_higher_monthly_interruption_share_means_a_shorter_time_between_interruptions():
    assert mtbf_from_monthly(0.25) < mtbf_from_monthly(0.05)
    # 5% a month is close to one interruption in twenty months
    assert mtbf_from_monthly(0.05) == pytest.approx(20 * 30 * 86400, rel=0.03)


def test_youngs_interval():
    assert young(0.005, 1000.0) == pytest.approx(math.sqrt(10.0))


def test_never_saving_costs_nothing_without_failures_and_grows_with_job_length():
    assert overhead(1.0, math.inf, 1e15, 3600.0) == pytest.approx(0.0, abs=1e-9)
    assert overhead(1.0, math.inf, 1e6, 86400.0) > overhead(1.0, math.inf, 1e6, 3600.0)


def test_saving_every_step_costs_more_for_short_steps():
    assert overhead(0.01, 1, 1e9, 60.0) > overhead(1.0, 1, 1e9, 60.0)


def test_the_formulas_interval_is_no_worse_than_the_extremes():
    mtbf, step, work = 9000.0, 1.0, 3600.0
    best = overhead(step, young(0.0042, mtbf) / step, mtbf, work)
    assert best <= overhead(step, 1, mtbf, work)
    assert best <= overhead(step, math.inf, mtbf, work)
