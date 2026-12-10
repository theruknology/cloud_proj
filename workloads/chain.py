"""Workload: a chain of plain compute steps, each as long as you say.

Covers two cases from the guide. Equal durations give the uniform workload
the textbook formula assumes. A few long durations among many short ones
give the "long job".
"""
import time

from durable import step, workflow


@step
def compute(index, seconds, result_bytes):
    time.sleep(seconds)  # pretend to work
    return "x" * result_bytes if result_bytes else index


@workflow
def chain(durations, result_bytes=0):
    """One step per entry in `durations` (seconds). `result_bytes` sets how much each step returns."""
    for index, seconds in enumerate(durations):
        compute(index, seconds, result_bytes)
    return len(durations)
