"""Workload: a data pipeline. One step splits the work, branches run side by side, one step joins.

With `stages` above 1 the split/branches/join pattern repeats, each stage feeding the next.
"""
import time

from durable import parallel, step, workflow


@step
def split(branches):
    return list(range(branches))


@step
def process(part, seconds):
    time.sleep(seconds)  # pretend to work
    return part


@step
def join(parts):
    return {"branches": len(parts), "total": sum(parts)}


@workflow
def pipeline(branches=4, branch_seconds=0.0, stages=1):
    joined = None
    for _ in range(stages):
        parts = split(branches)
        done = parallel(*(process.bind(part, branch_seconds) for part in parts))
        joined = join(done)
    return joined
