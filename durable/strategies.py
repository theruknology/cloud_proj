"""Recovery strategies: when do finished steps get saved to the journal?

A strategy is asked after every step that finishes. It sees the steps that
have finished but are not saved yet, and answers "save them now" or "wait".

One rule sits above every strategy and is enforced by the executor, not
here: a step with side effects (idempotent=False) is always saved at once.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence


@dataclass(frozen=True)
class CompletedStep:
    """A step that has run in this attempt and is not in the journal yet."""

    step_no: int
    name: str
    result: Any
    seconds: float      # how long the step took to run
    idempotent: bool


class Strategy:
    name = "strategy"

    def should_save(self, pending: Sequence[CompletedStep]) -> bool:
        raise NotImplementedError


class EveryStep(Strategy):
    """Save each step as it finishes. Slowest when healthy, loses the least on a crash."""

    name = "every_step"

    def should_save(self, pending):
        return True


class Restart(Strategy):
    """Save nothing. After a crash the workflow starts over (side-effect steps excepted)."""

    name = "restart"

    def should_save(self, pending):
        return False


class EveryK(Strategy):
    """Save once k steps have piled up, all in one write."""

    def __init__(self, k: int):
        if k < 1:
            raise ValueError("every_k needs k >= 1")
        self.k = k
        self.name = f"every_k:{k}"

    def should_save(self, pending):
        return len(pending) >= self.k


class EveryT(Strategy):
    """Save once a fixed amount of work (seconds of step time) has piled up.

    This is the periodic checkpoint of stream processors such as Apache Flink,
    where the user configures one interval and the system keeps to it.
    """

    def __init__(self, seconds: float):
        if seconds <= 0:
            raise ValueError("every_t needs a positive number of seconds")
        self.seconds = seconds
        self.name = f"every_t:{seconds:g}"

    def should_save(self, pending):
        return sum(step.seconds for step in pending) >= self.seconds


class Budget(Strategy):
    """Save as often as possible while spending at most a fraction of the running time on saves.

    This is the rule of CheckFreq (Mohan et al., FAST 2021): the interval is the
    measured cost of one save divided by the permitted overhead, and it is
    re-tuned as the measured cost changes. It never looks at the failure rate.
    """

    def __init__(self, fraction: float, estimator=None):
        if not 0 < fraction < 1:
            raise ValueError("budget needs a fraction between 0 and 1")
        from .adaptive import Estimator

        self.fraction = fraction
        self.estimator = estimator or Estimator()
        self.name = f"budget:{fraction:g}"

    def target_interval(self) -> float:
        return self.estimator.save_cost() / self.fraction

    def should_save(self, pending):
        return sum(step.seconds for step in pending) >= self.target_interval()


def make_strategy(name: str, estimator=None, workflow: str = "") -> Strategy:
    """Build a strategy from its name: 'every_step', 'restart', 'every_k:<k>', 'every_t:<seconds>',
    'budget:<fraction>', 'adaptive', one of the cut-down adaptive variants ('adaptive_nolook',
    'adaptive_nofail', 'adaptive_nocost'), or 'oracle:<seconds>'.

    `estimator` and `workflow` matter only to 'adaptive': the measurements it
    decides from, and the workflow whose step durations it looks up.
    """
    from .adaptive import VARIANTS, Adaptive  # imported here because adaptive.py builds on this module

    if name in VARIANTS:
        strategy = Adaptive(estimator, workflow, **VARIANTS[name])
        strategy.name = name
        return strategy
    if name.startswith("oracle:"):
        # The adaptive policy told the true failure gap (seconds per running workflow).
        strategy = Adaptive(estimator, workflow, known_mtbf=float(name.split(":", 1)[1]))
        strategy.name = name
        return strategy
    if name == "every_step":
        return EveryStep()
    if name == "restart":
        return Restart()
    kind, _, arg = name.partition(":")
    if kind == "every_k" and arg.isdigit():
        return EveryK(int(arg))
    if kind in ("every_t", "budget"):
        try:
            value = float(arg)
        except ValueError:
            raise ValueError(f"unknown recovery strategy: {name!r}") from None
        return EveryT(value) if kind == "every_t" else Budget(value, estimator)
    raise ValueError(f"unknown recovery strategy: {name!r}")
