"""The chaos injector: breaks worker containers on purpose, on a repeatable schedule.

A run has two halves. `build_timeline` turns a seed and a failure rate into
a fixed list of docker commands with times. `run_timeline` executes that
list. Keeping them apart means the same seed always breaks the same workers
at the same moments, so experiments can be repeated exactly.

    python -m durable.chaos --targets w1,w2,w3 --failure crash --mtbf 30 --duration 120
"""
from __future__ import annotations

import argparse
import json
import random
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

FAILURES = ("crash", "freeze", "partition", "preempt", "burst")


@dataclass(frozen=True)
class Event:
    at: float            # seconds after the start of the run
    command: list[str]   # arguments to `docker`
    kind: str            # the failure type this belongs to
    target: str          # container name


def _failure(kind: str, at: float, target: str, downtime: float, warning: float, network: str) -> list[Event]:
    """The docker commands that make up one failure of one container, with its recovery."""

    def event(offset: float, *command: str) -> Event:
        return Event(at + offset, list(command), kind, target)

    if kind in ("crash", "burst"):       # the machine dies; a replacement comes up later
        return [event(0, "kill", target), event(downtime, "start", target)]
    if kind == "freeze":                 # the machine hangs, then carries on as if nothing happened
        return [event(0, "pause", target), event(downtime, "unpause", target)]
    if kind == "partition":              # the machine keeps running but cannot reach anyone
        return [
            event(0, "network", "disconnect", network, target),
            event(downtime, "network", "connect", network, target),
        ]
    if kind == "preempt":                # spot instance: a warning, then the machine is taken away
        return [
            event(0, "kill", "--signal", "SIGTERM", target),
            event(warning, "kill", target),
            event(warning + downtime, "start", target),
        ]
    raise ValueError(f"unknown failure type: {kind!r}")


def _arrivals(rng: random.Random, duration: float, mtbf) -> list[float]:
    """The moments failures happen, for a steady rate or a schedule of rates."""
    phases = mtbf if isinstance(mtbf, (list, tuple)) else [(None, mtbf)]
    times, start = [], 0.0
    for until, gap in phases:
        end = duration if until is None else min(until, duration)
        at = start
        while gap is not None:
            at += rng.expovariate(1 / gap)   # memoryless, so starting afresh at a phase boundary is exact
            if at > end:
                break
            times.append(at)
        start = end
        if start >= duration:
            break
    return times


def build_timeline(
    rng: random.Random,
    duration: float,
    mtbf,
    targets: Sequence[str],
    failure: str,
    *,
    downtime: float = 5.0,
    warning: float = 2.0,
    burst_size: int = 2,
    network: str = "durable_default",
) -> list[Event]:
    """Plan the failures for one run.

    Failures arrive at random with an average gap of `mtbf` seconds across
    the whole group of targets (exponential gaps, the standard model of
    independent failures). `mtbf=None` means no failures at all. A container
    that is still down is never chosen again until it is back.

    `mtbf` can also be a schedule, for a failure rate that changes during the
    run: a list of (until_seconds, mtbf) phases in time order, where the last
    phase may have until_seconds=None to mean "to the end".
    """
    if failure not in FAILURES:
        raise ValueError(f"unknown failure type: {failure!r} (choose from {', '.join(FAILURES)})")
    if mtbf is None:
        return []

    out_for = (warning + downtime) if failure == "preempt" else downtime
    back_at = {target: 0.0 for target in targets}
    events: list[Event] = []
    for at in _arrivals(rng, duration, mtbf):
        up = [t for t in targets if back_at[t] <= at]
        if not up:
            continue
        victims = rng.sample(up, min(burst_size if failure == "burst" else 1, len(up)))
        for target in victims:
            events.extend(_failure(failure, at, target, downtime, warning, network))
            back_at[target] = at + out_for
    events.sort(key=lambda e: e.at)
    return events


class Docker:
    """Runs real docker commands."""

    def run(self, command: list[str]) -> None:
        done = subprocess.run(["docker", *command], capture_output=True, text=True)
        if done.returncode != 0:
            raise RuntimeError(done.stderr.strip() or f"docker {' '.join(command)} failed")


def run_timeline(
    events: Sequence[Event], docker, sleep=time.sleep, clock=time.monotonic, log_path=None, stop=None
) -> None:
    """Carry out a planned timeline, logging each command as a line of JSON.

    `stop` is an optional threading.Event; setting it ends the run early.
    """
    start = clock()
    log = open(log_path, "a") if log_path else None
    try:
        for event in events:
            wait = max(event.at - (clock() - start), 0)
            if stop is not None:
                if stop.wait(wait):
                    break
            elif wait > 0:
                sleep(wait)
            record = {
                "wall_time": time.time(), "at": event.at, "kind": event.kind,
                "target": event.target, "command": event.command, "ok": True,
            }
            try:
                docker.run(event.command)
            except Exception as e:  # one failed command must not end the experiment
                record["ok"] = False
                record["error"] = str(e)
            if log:
                log.write(json.dumps(record) + "\n")
                log.flush()
    finally:
        if log:
            log.close()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Break worker containers on a schedule.")
    parser.add_argument("--targets", required=True, help="container names, comma separated")
    parser.add_argument("--failure", choices=FAILURES, default="crash")
    parser.add_argument("--mtbf", type=float, required=True, help="average seconds between failures")
    parser.add_argument("--duration", type=float, required=True, help="seconds to keep injecting failures")
    parser.add_argument("--downtime", type=float, default=5.0, help="seconds a container stays broken")
    parser.add_argument("--warning", type=float, default=2.0, help="preempt: seconds between warning and kill")
    parser.add_argument("--burst-size", type=int, default=2)
    parser.add_argument("--network", default="durable_default")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--log", type=Path, help="file to append one JSON line per command to")
    args = parser.parse_args(argv)

    events = build_timeline(
        random.Random(args.seed), args.duration, args.mtbf, args.targets.split(","), args.failure,
        downtime=args.downtime, warning=args.warning, burst_size=args.burst_size, network=args.network,
    )
    print(f"{len(events)} docker commands planned over {args.duration:.0f} s")
    run_timeline(events, Docker(), log_path=args.log)


if __name__ == "__main__":
    main()
