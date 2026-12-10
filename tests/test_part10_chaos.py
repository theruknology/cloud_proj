"""Part 10: breaking workers on purpose, on a repeatable schedule."""
import json
import random
import statistics

import pytest

from durable import step, workflow
from durable.chaos import Event, build_timeline, run_timeline
from durable.executor import run_claim, submit_workflow

WORKERS = ["worker-1", "worker-2", "worker-3"]


def timeline(failure, seed=1, duration=600, mtbf=60, **options):
    return build_timeline(random.Random(seed), duration, mtbf, WORKERS, failure, **options)


def commands(events):
    return [(round(e.at, 6), e.command) for e in events]


# -- what each failure type does ---------------------------------------------

def test_a_crash_kills_the_container_and_starts_it_again_later():
    events = timeline("crash", downtime=5)
    first, restart = events[0], next(e for e in events if e.command[0] == "start")

    assert first.command == ["kill", first.target]
    assert restart.command == ["start", first.target]
    assert restart.at == pytest.approx(first.at + 5)


def test_a_freeze_pauses_and_later_unpauses():
    events = timeline("freeze", downtime=8)
    first, thaw = events[0], next(e for e in events if e.command[0] == "unpause")

    assert first.command == ["pause", first.target]
    assert thaw.command == ["unpause", first.target]
    assert thaw.at == pytest.approx(first.at + 8)


def test_a_partition_disconnects_and_later_reconnects_the_network():
    events = timeline("partition", downtime=8, network="durable_default")
    first, heal = events[0], next(e for e in events if e.command[:2] == ["network", "connect"])

    assert first.command == ["network", "disconnect", "durable_default", first.target]
    assert heal.command == ["network", "connect", "durable_default", first.target]
    assert heal.at == pytest.approx(first.at + 8)


def test_a_preemption_warns_first_then_kills():
    events = [e for e in timeline("preempt", warning=2, downtime=5) if True]
    warn = events[0]
    kill = next(e for e in events if e.command == ["kill", warn.target])
    start = next(e for e in events if e.command == ["start", warn.target])

    assert warn.command == ["kill", "--signal", "SIGTERM", warn.target]
    assert kill.at == pytest.approx(warn.at + 2)
    assert start.at == pytest.approx(warn.at + 2 + 5)


def test_a_burst_kills_several_workers_at_the_same_moment():
    events = timeline("burst", burst_size=2, downtime=5)
    first_moment = events[0].at
    killed = [e.target for e in events if e.at == first_moment and e.command[0] == "kill"]

    assert len(killed) == 2 and len(set(killed)) == 2


def test_unknown_failure_type_is_rejected():
    with pytest.raises(ValueError):
        timeline("meteor")


# -- the schedule ------------------------------------------------------------

def test_the_same_seed_gives_the_same_schedule():
    assert commands(timeline("crash", seed=7)) == commands(timeline("crash", seed=7))


def test_a_different_seed_gives_a_different_schedule():
    assert commands(timeline("crash", seed=7)) != commands(timeline("crash", seed=8))


def test_events_are_in_time_order_and_inside_the_run():
    events = timeline("crash", duration=600, downtime=5)
    times = [e.at for e in events]

    assert times == sorted(times)
    assert all(0 <= e.at for e in events)
    assert all(e.at <= 600 for e in events if e.command[0] == "kill")


def test_average_gap_between_failures_matches_the_mtbf():
    events = timeline("crash", duration=200_000, mtbf=60, downtime=0.001)
    kills = [e.at for e in events if e.command[0] == "kill"]
    gaps = [b - a for a, b in zip(kills, kills[1:])]

    assert statistics.mean(gaps) == pytest.approx(60, rel=0.1)


def test_a_worker_that_is_down_is_not_hit_again():
    """With one worker and long downtime, a new failure must wait until the worker is back."""
    events = build_timeline(random.Random(1), 600, 5, ["only"], "crash", downtime=30)
    down_until = -1.0
    for e in events:
        if e.command[0] == "kill":
            assert e.at >= down_until
            down_until = e.at + 30


def test_no_failures_when_mtbf_is_none():
    assert build_timeline(random.Random(1), 600, None, WORKERS, "crash") == []


# -- running a schedule ------------------------------------------------------

class FakeDocker:
    def __init__(self, fail_on=None):
        self.ran = []
        self.fail_on = fail_on

    def run(self, command):
        self.ran.append(command)
        if self.fail_on and command[0] == self.fail_on:
            raise RuntimeError("docker said no")


class FakeTime:
    def __init__(self):
        self.now = 0.0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        assert seconds >= 0
        self.now += seconds


EVENTS = [
    Event(1.0, ["kill", "worker-1"], "crash", "worker-1"),
    Event(4.0, ["start", "worker-1"], "crash", "worker-1"),
]


def test_run_executes_each_command_at_its_time():
    docker, time = FakeDocker(), FakeTime()
    seen_at = []
    docker.run = lambda command, real=docker.run: (seen_at.append(time.now), real(command))

    run_timeline(EVENTS, docker, sleep=time.sleep, clock=time.clock)

    assert docker.ran == [["kill", "worker-1"], ["start", "worker-1"]]
    assert seen_at == [1.0, 4.0]


def test_run_logs_every_event(tmp_path):
    log = tmp_path / "chaos.jsonl"
    time = FakeTime()

    run_timeline(EVENTS, FakeDocker(), sleep=time.sleep, clock=time.clock, log_path=log)

    lines = [json.loads(line) for line in log.read_text().splitlines()]
    assert [(l["kind"], l["target"], l["command"], l["ok"]) for l in lines] == [
        ("crash", "worker-1", ["kill", "worker-1"], True),
        ("crash", "worker-1", ["start", "worker-1"], True),
    ]
    assert all("wall_time" in l for l in lines)  # real timestamps, to line up with the metrics later


def test_a_docker_error_is_logged_and_the_run_goes_on(tmp_path):
    log = tmp_path / "chaos.jsonl"
    docker, time = FakeDocker(fail_on="kill"), FakeTime()

    run_timeline(EVENTS, docker, sleep=time.sleep, clock=time.clock, log_path=log)

    lines = [json.loads(line) for line in log.read_text().splitlines()]
    assert [l["ok"] for l in lines] == [False, True]
    assert "docker said no" in lines[0]["error"]


# -- the worker's side of a preemption warning ---------------------------------

@step
def cheap(n):
    return n


@workflow
def three_cheap_steps():
    return [cheap(1), cheap(2), cheap(3)]


def test_after_a_preemption_warning_every_step_is_saved_at_once(store):
    """Under 'restart' nothing would normally be saved; a warning overrides that."""
    wf_id = submit_workflow(store, three_cheap_steps, strategy="restart")
    claim = store.claim("worker-a", lease_seconds=10)

    run_claim(store, claim, save_now=lambda: True)

    assert sorted(store.load_journal(wf_id)) == [1, 2, 3]


def test_a_warned_worker_takes_no_new_work(store, dsn):
    from durable.worker import Worker

    wf_id = submit_workflow(store, three_cheap_steps)
    worker = Worker(dsn, "worker-a")
    try:
        worker.preempted.set()  # what the SIGTERM handler does
        assert worker.run_once() is None
    finally:
        worker.close()

    assert store.get_workflow(wf_id)["status"] == "pending"
