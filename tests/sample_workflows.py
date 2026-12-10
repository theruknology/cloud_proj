"""Workflows that real worker processes run in the part 5 tests.

Each step appends its name to a trace file, so a test can count how many
times each step really ran across several processes.
"""
import os
import time

from durable import step, workflow


def _trace(path, name):
    with open(path, "a") as f:
        f.write(name + "\n")
        f.flush()
        os.fsync(f.fileno())


@step
def step_a(trace_path):
    _trace(trace_path, "a")
    return "a"


@step
def step_b(trace_path):
    _trace(trace_path, "b")
    # Hang here until the test allows it to finish, so the test can kill the process mid-step.
    while not os.path.exists(trace_path + ".go"):
        time.sleep(0.05)
    return "b"


@step
def step_c(trace_path):
    _trace(trace_path, "c")
    return "c"


@workflow
def traced_abc(trace_path):
    return [step_a(trace_path), step_b(trace_path), step_c(trace_path)]
