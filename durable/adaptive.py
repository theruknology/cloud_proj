"""The adaptive recovery strategy: our own design.

The textbook answer to "how often should I checkpoint" is Young's formula:

    best interval = sqrt(2 x save cost x mean time between failures)

It assumes every checkpoint costs the same, that you can checkpoint at any
moment, and that the failure rate is known and steady. None of that holds
for workflows, so this policy applies the formula with live measurements,
at the only moments a workflow can save (between steps):

  * the save cost is measured from this worker's real journal writes
  * the failure rate is measured from takeovers recorded in the database
  * unsaved work is measured in seconds of step time, not in step counts,
    so one expensive step counts for more than many cheap ones
  * it looks one step ahead, using durations learned from earlier runs,
    and saves before a step it expects to be long
"""
from __future__ import annotations

import math
import time
from typing import Callable, Sequence

from .strategies import CompletedStep, Strategy


def optimal_interval(save_cost: float, mtbf: float) -> float:
    """Young's formula: seconds of work to do between saves."""
    return math.sqrt(2 * save_cost * mtbf)


class Estimator:
    """What one worker has measured so far. Shared by every workflow that worker runs."""

    def __init__(
        self,
        failure_stats: Callable[[float], tuple[int, float]] | None = None,
        window: float = 120.0,            # seconds of history the failure rate is taken from
        refresh: float = 2.0,             # seconds between looks at the database
        prior_mtbf: float = 120.0,        # what to assume before any failure data exists
        default_save_cost: float = 0.005,
        smoothing: float = 0.2,           # weight of each new measurement
        clock: Callable[[], float] = time.monotonic,
    ):
        self.failure_stats = failure_stats
        self.window = window
        self.refresh = refresh
        self.prior_mtbf = prior_mtbf
        self.smoothing = smoothing
        self.default_save_cost = default_save_cost
        self._clock = clock
        self._save_cost = default_save_cost
        self._steps: dict[tuple[str, int], float] = {}
        self._totals: dict[str, list] = {}   # workflow -> [sum of its steps' durations, how many steps]
        self._mtbf: float | None = None
        self._mtbf_at = 0.0

    def _blend(self, old: float, new: float) -> float:
        """Moving average: recent measurements count for more, but one outlier cannot take over."""
        return old + self.smoothing * (new - old)

    # -- save cost -----------------------------------------------------------

    def observe_save(self, seconds: float) -> None:
        self._save_cost = self._blend(self._save_cost, seconds)

    def save_cost(self) -> float:
        return self._save_cost

    # -- step durations ------------------------------------------------------

    def observe_step(self, workflow: str, step_no: int, seconds: float) -> None:
        key = (workflow, step_no)
        old = self._steps.get(key)
        new = seconds if old is None else self._blend(old, seconds)
        self._steps[key] = new
        total = self._totals.setdefault(workflow, [0.0, 0])   # kept up to date so the average is cheap
        total[0] += new - (old or 0.0)
        total[1] += old is None

    def expected_step_seconds(self, workflow: str, step_no: int) -> float:
        """How long this step usually takes; the workflow's average if it has not been seen."""
        if (workflow, step_no) in self._steps:
            return self._steps[(workflow, step_no)]
        if workflow in self._totals:
            total, count = self._totals[workflow]
            return total / count
        if not self._steps:
            return 0.0
        return sum(t for t, _ in self._totals.values()) / sum(n for _, n in self._totals.values())

    # -- failure rate --------------------------------------------------------

    def mtbf(self) -> float:
        """Estimated seconds one running workflow goes between failures."""
        if self.failure_stats is None:
            return self.prior_mtbf
        now = self._clock()
        if self._mtbf is None or now - self._mtbf_at >= self.refresh:
            takeovers, running_seconds = self.failure_stats(self.window)
            # Workflow-seconds observed, over failures observed. The prior counts as one
            # failure in prior_mtbf seconds, so an empty history does not mean "never fails".
            self._mtbf = (running_seconds + self.prior_mtbf) / (takeovers + 1)
            self._mtbf_at = now
        return self._mtbf


class Adaptive(Strategy):
    """The full policy, or a cut-down variant of it for the ablation study.

    lookahead=False         ignore how long the next step is expected to take
    measure_failures=False  never look at the failure history; assume the prior
    measure_cost=False      assume the default save cost instead of measuring it
    known_mtbf              the oracle: use this true failure gap instead of an estimate
    """

    name = "adaptive"

    def __init__(
        self,
        estimator: Estimator | None = None,
        workflow: str = "",
        *,
        lookahead: bool = True,
        measure_failures: bool = True,
        measure_cost: bool = True,
        known_mtbf: float | None = None,
    ):
        self.estimator = estimator or Estimator()
        self.workflow = workflow
        self.lookahead = lookahead
        self.measure_failures = measure_failures
        self.measure_cost = measure_cost
        self.known_mtbf = known_mtbf

    def _mtbf(self) -> float:
        if self.known_mtbf is not None:
            return self.known_mtbf
        return self.estimator.mtbf() if self.measure_failures else self.estimator.prior_mtbf

    def target_interval(self) -> float:
        """Seconds of work the policy currently wants between saves."""
        cost = self.estimator.save_cost() if self.measure_cost else self.estimator.default_save_cost
        return optimal_interval(cost, self._mtbf())

    def should_save(self, pending: Sequence[CompletedStep]) -> bool:
        unsaved = sum(step.seconds for step in pending)
        next_step = 0.0
        if self.lookahead:
            next_step = self.estimator.expected_step_seconds(self.workflow, pending[-1].step_no + 1)
        # We can only save now or after the next step. Saving now is the closer of
        # the two to the target interval once unsaved + half the next step passes it.
        return unsaved + next_step / 2 >= self.target_interval()


VARIANTS = {
    "adaptive": {},
    "adaptive_nolook": {"lookahead": False},
    "adaptive_nofail": {"measure_failures": False},
    "adaptive_nocost": {"measure_cost": False},
}
