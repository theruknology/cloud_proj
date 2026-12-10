"""A simulator of the runtime, for conditions a laptop cannot host.

It moves a clock from event to event instead of sleeping, so an hour of
cluster time takes a moment. The decisions are not modelled: the strategies
are the runtime's own classes (durable.strategies, durable.adaptive), fed by
an Estimator that reads the simulated clock and the simulated failure
history. What is modelled is everything around them:

  * workers claim the oldest workflow that is waiting or whose lease ran out
  * a step takes its duration plus a small fixed overhead
  * a save takes a fixed time plus a little per step written
  * a killed worker loses its unsaved steps and its measurements, and comes
    back after its downtime; its workflow waits for the lease to run out
  * leases are renewed three times per lease length, as in the runtime

The handful of timing constants in `Timing` were measured on the real system.
Database contention is not modelled: a save costs the same however many
workers are saving at once.
"""
from __future__ import annotations

import heapq
import itertools
import random
from dataclasses import dataclass, field

from durable.adaptive import Estimator
from durable.chaos import build_timeline
from durable.metrics import percentile
from durable.strategies import CompletedStep, make_strategy


@dataclass
class Timing:
    step_overhead: float = 0.0005     # per step, on top of its own duration
    save_base: float = 0.0042         # one journal write
    save_per_step: float = 0.00003    # extra per step in the same write
    claim: float = 0.004              # claiming a workflow and loading its journal
    replay_per_step: float = 0.00002  # skipping one saved step on replay
    finish: float = 0.004             # marking the workflow completed
    restart: float = 0.45             # a container coming back up, after its downtime
    poll: float = 0.2                 # an idle worker's wait between looks


@dataclass
class SimConfig:
    durations: list                   # step durations of one workflow, seconds
    count: int                        # workflows submitted at time 0
    strategy: str = "every_step"
    workers: int = 3
    lease: float = 1.0
    mtbf: object = None               # cluster-wide seconds between failures, a schedule, or None
    downtime: float = 1.0
    window: float = 120.0             # adaptive: seconds of failure history
    seed: int = 1
    horizon: float = 100_000.0        # give up after this much simulated time
    timing: Timing = field(default_factory=Timing)


class _Workflow:
    __slots__ = ("index", "saved", "state", "free_at", "started", "finished", "epoch", "owner")

    def __init__(self, index):
        self.index = index
        self.saved = 0            # steps safely in the journal
        self.state = "pending"    # pending, running, done
        self.free_at = 0.0        # when its lease runs out (if its worker died)
        self.started = None
        self.finished = None
        self.epoch = 0
        self.owner = None


class _Worker:
    __slots__ = ("name", "alive", "life", "estimator", "workflow", "claimed_at")

    def __init__(self, name):
        self.name = name
        self.alive = True
        self.life = 0             # goes up when the worker is killed; old events are then ignored
        self.estimator = None
        self.workflow = None
        self.claimed_at = 0.0


class Simulation:
    def __init__(self, config: SimConfig):
        self.config = config
        self.t = config.timing
        self.now = 0.0
        self._heap = []
        self._order = itertools.count()
        self.workflows = [_Workflow(i) for i in range(config.count)]
        self.workers = [_Worker(f"w{i}") for i in range(config.workers)]
        self.takeover_times: list[float] = []
        self.saves = 0
        self.steps_run = 0
        self.wasted_seconds = 0.0
        self.remaining = config.count
        self._next_pending = 0      # workflows are claimed oldest first
        self._orphans: list[_Workflow] = []
        self._stats_cache = (None, None)

    # -- plumbing ----------------------------------------------------------

    def _at(self, when, fn, *args):
        heapq.heappush(self._heap, (when, next(self._order), fn, args))

    def _failure_stats(self, window: float):
        # Every worker asks the same question; answer it once per simulated second.
        key = (window, int(self.now))
        if self._stats_cache[0] != key:
            self._stats_cache = (key, self._count_failures(window))
        return self._stats_cache[1]

    def _count_failures(self, window: float):
        since = self.now - window
        takeovers = sum(1 for at in self.takeover_times if at > since)
        running = 0.0
        for w in self.workflows:
            if w.started is None:
                continue
            end = w.finished if w.finished is not None else self.now
            if end > since:
                running += end - max(w.started, since)
        return takeovers, running

    def _new_estimator(self) -> Estimator:
        return Estimator(failure_stats=self._failure_stats, window=self.config.window, clock=lambda: self.now)

    # -- the worker loop -----------------------------------------------------

    def _look_for_work(self, worker, life):
        if life != worker.life or not worker.alive:
            return
        workflow = None
        ready = [w for w in self._orphans if w.free_at <= self.now]
        if ready:
            workflow = min(ready, key=lambda w: w.index)
            self._orphans.remove(workflow)
            self.takeover_times.append(self.now)
        elif self._next_pending < len(self.workflows):
            workflow = self.workflows[self._next_pending]
            self._next_pending += 1
        if workflow is None:
            self._at(self.now + self.t.poll, self._look_for_work, worker, life)
            return
        workflow.state = "running"
        workflow.epoch += 1
        workflow.owner = worker
        if workflow.started is None:
            workflow.started = self.now
        worker.workflow = workflow
        worker.claimed_at = self.now
        strategy = make_strategy(self.config.strategy, worker.estimator, "wf")
        begin = self.now + self.t.claim + self.t.replay_per_step * workflow.saved
        self._at(begin, self._start_step, worker, life, workflow, workflow.saved, [], strategy)

    def _start_step(self, worker, life, workflow, index, pending, strategy):
        if life != worker.life:
            return
        if index >= len(self.config.durations):
            self._at(self.now + self.t.finish, self._finish, worker, life, workflow)
            return
        seconds = self.config.durations[index]
        self._at(self.now + seconds + self.t.step_overhead, self._end_step, worker, life, workflow, index, pending, strategy, seconds)

    def _end_step(self, worker, life, workflow, index, pending, strategy, seconds):
        if life != worker.life:
            return
        self.steps_run += 1
        worker.estimator.observe_step("wf", index + 1, seconds)
        pending.append(CompletedStep(index + 1, "compute", None, seconds, True))
        if strategy.should_save(pending):
            cost = self.t.save_base + self.t.save_per_step * len(pending)
            self._at(self.now + cost, self._saved, worker, life, workflow, index, pending, strategy, cost)
        else:
            self._start_step(worker, life, workflow, index + 1, pending, strategy)

    def _saved(self, worker, life, workflow, index, pending, strategy, cost):
        if life != worker.life:
            return
        worker.estimator.observe_save(cost)
        self.saves += 1
        workflow.saved = index + 1
        pending.clear()
        self._start_step(worker, life, workflow, index + 1, pending, strategy)

    def _finish(self, worker, life, workflow):
        if life != worker.life:
            return
        workflow.state = "done"
        workflow.finished = self.now
        workflow.owner = None
        worker.workflow = None
        self.remaining -= 1
        self._look_for_work(worker, life)

    # -- failures ------------------------------------------------------------

    def _kill(self, worker):
        if not worker.alive:
            return
        worker.alive = False
        worker.life += 1
        workflow = worker.workflow
        if workflow is not None:
            # The lease was last renewed at the most recent heartbeat; it runs out one lease after that.
            beat = self.config.lease / 3
            last_renewal = worker.claimed_at + int((self.now - worker.claimed_at) / beat) * beat
            workflow.free_at = last_renewal + self.config.lease
            workflow.owner = None
            self._orphans.append(workflow)
            worker.workflow = None

    def _start(self, worker):
        if worker.alive:
            return
        worker.alive = True
        worker.estimator = self._new_estimator()   # a new process remembers nothing
        self._at(self.now + self.t.restart, self._look_for_work, worker, worker.life)

    # -- running -------------------------------------------------------------

    def run(self) -> dict:
        c = self.config
        by_name = {w.name: w for w in self.workers}
        for worker in self.workers:
            worker.estimator = self._new_estimator()
            self._at(0.0, self._look_for_work, worker, worker.life)
        # The same planner the real chaos injector uses, so a seed means the same thing in both.
        for event in build_timeline(random.Random(c.seed), c.horizon, c.mtbf, list(by_name), "crash", downtime=c.downtime):
            self._at(event.at, self._kill if event.command[0] == "kill" else self._start, by_name[event.target])

        total_work = sum(c.durations)
        while self._heap and self.remaining:
            when, _, fn, args = heapq.heappop(self._heap)
            if when > c.horizon:
                break
            self.now = when
            fn(*args)

        done = [w for w in self.workflows if w.finished is not None]
        times = sorted(w.finished - w.started for w in done)
        return {
            "completed": len(done),
            "unfinished": c.count - len(done),
            "run_seconds": {
                "mean": sum(times) / len(times) if times else None,
                "p50": percentile(times, 50), "p95": percentile(times, 95), "p99": percentile(times, 99),
                "values": times,
            },
            "makespan_seconds": max((w.finished for w in done), default=None),
            "takeovers": len(self.takeover_times),
            "saves": self.saves,
            "work_seconds": total_work,
            # Time beyond the work itself, as a fraction of the work: saving, waiting and redoing together.
            "overhead": (sum(times) / len(times) / total_work - 1) if times and total_work else None,
        }


def simulate(config: SimConfig) -> dict:
    return Simulation(config).run()
