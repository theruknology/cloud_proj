"""What a user imports to write workflows: @step, @workflow, current_step_key."""
from __future__ import annotations

import contextvars
import functools
from dataclasses import dataclass
from typing import Callable

# The execution the current thread is inside, if any. Set by the executor.
_current_execution: contextvars.ContextVar = contextvars.ContextVar("durable_execution", default=None)

# Idempotency key of the step this thread is running, if any. Each parallel branch has its own.
_current_step_key: contextvars.ContextVar = contextvars.ContextVar("durable_step_key", default=None)

# Workflow name -> definition. Filled in as modules with @workflow are imported.
WORKFLOWS: dict[str, "WorkflowDef"] = {}


@dataclass(frozen=True)
class StepDef:
    name: str
    fn: Callable
    idempotent: bool
    retries: int = 0                      # extra tries after the first one fails
    backoff_seconds: float = 0.1          # wait before the first retry; doubles each time
    compensation: Callable | None = None  # undoes this step if the workflow later fails


@dataclass(frozen=True)
class BoundStep:
    """A step together with its arguments, not run yet. Made by `some_step.bind(...)`."""

    step_def: StepDef
    args: tuple
    kwargs: dict


@dataclass(frozen=True)
class WorkflowDef:
    name: str
    fn: Callable


def step(
    fn=None,
    *,
    idempotent: bool = True,
    name: str | None = None,
    retries: int = 0,
    backoff_seconds: float = 0.1,
    compensation: Callable | None = None,
):
    """Mark a function as a step.

    Inside a workflow, its result is recorded so it is not repeated after a
    crash.

    idempotent=False   for steps with side effects that must never happen
                       twice (charging a card, sending an email).
    retries=N          try again up to N times if the step raises an error,
                       waiting backoff_seconds, then twice that, and so on.
    compensation=fn    if the workflow later fails for good, fn(result) is
                       called to undo this step (for example a refund).
    """

    def decorate(fn):
        step_def = StepDef(name or fn.__name__, fn, idempotent, retries, backoff_seconds, compensation)

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            execution = _current_execution.get()
            if execution is None or _current_step_key.get() is not None:
                return fn(*args, **kwargs)  # plain call: outside a workflow, or nested in a step
            return execution.call_step(step_def, args, kwargs)

        wrapper.step_def = step_def
        wrapper.bind = lambda *args, **kwargs: BoundStep(step_def, args, kwargs)
        return wrapper

    return decorate(fn) if fn is not None else decorate


def workflow(fn=None, *, name: str | None = None):
    """Mark a function as a workflow and register it under its name.

    The function body must be deterministic: no random numbers, clock reads
    or network calls outside of steps.
    """

    def decorate(fn):
        workflow_def = WorkflowDef(name or fn.__name__, fn)
        existing = WORKFLOWS.get(workflow_def.name)
        if existing and (existing.fn.__module__, existing.fn.__qualname__) != (fn.__module__, fn.__qualname__):
            # Workers find workflows by name, so a second one would silently replace the first.
            raise ValueError(
                f"two workflows are named '{workflow_def.name}': "
                f"{existing.fn.__module__}.{existing.fn.__qualname__} and {fn.__module__}.{fn.__qualname__}"
            )
        WORKFLOWS[workflow_def.name] = workflow_def
        fn.workflow_def = workflow_def
        return fn

    return decorate(fn) if fn is not None else decorate


def current_step_key() -> str | None:
    """Idempotency key of the step being run: the same on every retry of it.

    Send this with calls to outside services so they can ignore repeats.
    """
    return _current_step_key.get()


def parallel(*bound_steps: BoundStep) -> list:
    """Run several steps side by side and wait for all of them.

        results = parallel(resize.bind(photo_1), resize.bind(photo_2))

    Results come back in the order the steps were given. Each branch is
    journaled on its own, so after a crash only unfinished branches run
    again. If a branch fails for good, the others still finish, and then the
    failure is raised.
    """
    execution = _current_execution.get()
    if execution is None or _current_step_key.get() is not None:
        return [b.step_def.fn(*b.args, **b.kwargs) for b in bound_steps]  # plain calls, one after another
    return execution.call_parallel(bound_steps)
