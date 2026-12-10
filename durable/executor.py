"""Runs one claimed workflow, replaying its journal first."""
from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable

from .adaptive import Estimator
from .api import WORKFLOWS, StepDef, _current_execution, _current_step_key
from .errors import FencedError, NonDeterminismError, StepFailedError, StepResultError, StoreUnavailableError
from .store import Claim, Store
from .trace import NoTracer
from .strategies import CompletedStep, make_strategy

_sleep = time.sleep  # the wait between retries; tests replace it
MAX_PARALLEL = 32    # most branches of one parallel block running at once


def _as_json(value: Any, what: str) -> Any:
    """Return the value as it will look when read back from the journal.

    Passing every result through JSON means a step returns the same thing
    whether it just ran or was replayed (for example a tuple becomes a list
    both times).
    """
    try:
        return json.loads(json.dumps(value))
    except (TypeError, ValueError) as e:
        raise StepResultError(f"{what} returned a value that cannot be saved as JSON: {e}") from e


class Execution:
    """One attempt at running a workflow."""

    def __init__(
        self,
        store: Store,
        claim: Claim,
        is_fenced: Callable[[], bool] = lambda: False,
        save_now: Callable[[], bool] = lambda: False,
        tracer=None,
        estimator=None,
    ):
        self.store = store
        self.claim = claim
        self.tracer = tracer or NoTracer()
        self.estimator = estimator or Estimator()  # what the adaptive strategy decides from
        self.is_fenced = is_fenced
        self.save_now = save_now
        self.strategy = make_strategy(claim.strategy, self.estimator, claim.name)
        self.journal = store.load_journal(claim.workflow_id)
        self.step_no = 0
        self.pending: list[CompletedStep] = []  # finished in this attempt, not saved yet
        self.succeeded: list[tuple[StepDef, Any]] = []  # every step that has succeeded, replayed or not

    def trace(self, event: str, **fields) -> None:
        self.tracer.emit(event, wf=self.claim.workflow_id, epoch=self.claim.epoch, **fields)

    def _replayed(self, step_no: int, step_def: StepDef):
        """The journal entry for this step if it has one, after checking it is the same step."""
        saved = self.journal.get(step_no)
        if saved is not None and saved.step_name != step_def.name:
            raise NonDeterminismError(
                f"Non-deterministic workflow: step {step_no} is '{step_def.name}' "
                f"but the journal recorded '{saved.step_name}'"
            )
        if saved is not None:
            self.trace("replayed", step=step_no, name=step_def.name)
        return saved

    def _finished(self, step_no: int, step_def: StepDef, result, seconds: float) -> None:
        """A step just succeeded: remember it, and save if the strategy says so."""
        self.estimator.observe_step(self.claim.name, step_no, seconds)
        self.pending.append(CompletedStep(step_no, step_def.name, result, seconds, step_def.idempotent))
        # A side effect must never be repeated, so it is saved whatever the strategy says.
        # So is everything once the machine has been warned it is about to be taken away.
        if not step_def.idempotent or self.save_now() or self.strategy.should_save(self.pending):
            self.save_pending()

    def _check_not_fenced(self) -> None:
        if self.is_fenced():  # a heartbeat was refused: do not start more work
            raise FencedError(f"workflow {self.claim.workflow_id}: lease was lost")

    def call_step(self, step_def: StepDef, args, kwargs):
        self.step_no += 1
        step_no = self.step_no
        saved = self._replayed(step_no, step_def)
        if saved is not None:
            if saved.error is not None:
                raise StepFailedError(saved.error)  # it failed for good last time; same outcome now
            self.succeeded.append((step_def, saved.result))
            return saved.result

        self._check_not_fenced()
        try:
            result, seconds = self._run_with_retries(step_def, args, kwargs, step_no)
        except StepFailedError as e:
            # Record the failure, so a replay does not try the step again and take a different path.
            self.save_pending(failed=(step_no, step_def.name, None, str(e)))
            raise
        self.succeeded.append((step_def, result))
        self._finished(step_no, step_def, result, seconds)
        return result

    def call_parallel(self, bound_steps) -> list:
        """Run steps side by side. Each branch gets its own step number, fixed before anything runs."""
        first = self.step_no + 1
        self.step_no += len(bound_steps)
        results: dict[int, Any] = {}       # position -> result
        errors: dict[int, Exception] = {}  # position -> why that branch failed
        to_run = []
        for i, bound in enumerate(bound_steps):
            saved = self._replayed(first + i, bound.step_def)
            if saved is None:
                to_run.append(i)
            elif saved.error is not None:
                errors[i] = StepFailedError(saved.error)
            else:
                results[i] = saved.result

        if to_run:
            self._check_not_fenced()
            with ThreadPoolExecutor(max_workers=min(len(to_run), MAX_PARALLEL)) as pool:
                futures = {
                    pool.submit(
                        self._run_with_retries,
                        bound_steps[i].step_def, bound_steps[i].args, bound_steps[i].kwargs, first + i,
                    ): i
                    for i in to_run
                }
                # Branches run on other threads; the journal is only written from this one.
                for future in as_completed(futures):
                    i = futures[future]
                    step_def = bound_steps[i].step_def
                    try:
                        result, seconds = future.result()
                    except StepFailedError as e:
                        errors[i] = e
                        self.save_pending(failed=(first + i, step_def.name, None, str(e)))
                    except Exception as e:
                        errors[i] = e
                    else:
                        results[i] = result
                        self._finished(first + i, step_def, result, seconds)

        for i in sorted(results):
            self.succeeded.append((bound_steps[i].step_def, results[i]))
        if errors:
            raise errors[min(errors)]  # every branch has finished; report the earliest failure
        return [results[i] for i in range(len(bound_steps))]

    def _run_with_retries(self, step_def: StepDef, args, kwargs, step_no: int):
        """Run the step body, on whichever thread calls this.

        Returns (result as JSON, seconds the successful try took), or raises
        StepFailedError once the retries run out. Touches no shared state.
        """
        token = _current_step_key.set(f"{self.claim.workflow_id}:{step_no}")
        self.trace("step_start", step=step_no, name=step_def.name)
        try:
            attempt = 0
            while True:
                started = time.perf_counter()
                try:
                    result = step_def.fn(*args, **kwargs)
                    seconds = time.perf_counter() - started
                    result = _as_json(result, f"step '{step_def.name}'")
                    self.trace("step_end", step=step_no, name=step_def.name, seconds=seconds)
                    return result, seconds
                except StepResultError:
                    raise
                except Exception as e:
                    if attempt >= step_def.retries:
                        message = f"step '{step_def.name}' failed: {type(e).__name__}: {e}"
                        self.trace("step_failed", step=step_no, name=step_def.name)
                        raise StepFailedError(message) from e
                _sleep(step_def.backoff_seconds * 2**attempt)
                attempt += 1
        finally:
            _current_step_key.reset(token)

    def save_pending(self, failed: tuple | None = None) -> None:
        """Write every unsaved step to the journal in one go, plus a failed step if given."""
        entries = [(s.step_no, s.name, s.result) for s in self.pending]
        if failed:
            entries.append(failed)
        if not entries:
            return
        started = time.perf_counter()
        self.store.append_journal_many(self.claim.workflow_id, self.claim.epoch, entries)
        seconds = time.perf_counter() - started
        self.estimator.observe_save(seconds)
        self.trace("save", count=len(entries), seconds=seconds)
        self.pending.clear()

    def compensate(self) -> list[str]:
        """Undo the steps that succeeded, newest first. Returns the errors of compensations that failed.

        Each compensation runs as a step of its own, so it is journaled and is
        not repeated if the worker crashes halfway through undoing.
        """
        errors = []
        for step_def, result in reversed(list(self.succeeded)):
            if step_def.compensation is None:
                continue
            # A compensation written as a @step brings its own retry settings.
            own = getattr(step_def.compensation, "step_def", None)
            undo = StepDef(
                name=f"compensate:{step_def.name}",
                fn=own.fn if own else step_def.compensation,
                idempotent=False,
                retries=own.retries if own else 0,
                backoff_seconds=own.backoff_seconds if own else 0.1,
            )
            try:
                self.call_step(undo, (result,), {})
            except StepFailedError as e:
                errors.append(str(e))
        return errors


def submit_workflow(
    store: Store, workflow_fn, *args, workflow_id: str | None = None, strategy: str = "every_step", **kwargs
) -> str:
    """Queue a workflow function to be run with these arguments.

    `strategy` picks the recovery strategy: 'every_step', 'restart' or 'every_k:<k>'.
    """
    name = workflow_fn.workflow_def.name
    return store.submit(name, {"args": list(args), "kwargs": kwargs}, workflow_id=workflow_id, strategy=strategy)


def run_claim(
    store: Store,
    claim: Claim,
    is_fenced: Callable[[], bool] = lambda: False,
    save_now: Callable[[], bool] = lambda: False,
    tracer=None,
    estimator=None,
) -> str:
    """Run a claimed workflow to the end. Returns 'completed', 'failed', 'fenced' or 'abandoned'.

    'fenced' means another worker took the workflow over while this one was
    running it; this worker's writes were rejected and it simply stops.
    `is_fenced` lets the caller (the worker's heartbeat) report a lost lease
    early, so no further steps are started. `save_now` lets the caller
    demand that every step be saved from now on, whatever the strategy says
    (used when the machine has been warned it will be taken away).

    'abandoned' means the database could not be reached. That is not the
    workflow's fault, so nothing is failed or undone; the workflow is left
    for whoever claims it once its lease runs out.

    Only ordinary exceptions fail the workflow. Anything harsher (the process
    being killed) leaves it as it is, for another worker to pick up.
    """
    tracer = tracer or NoTracer()

    def ended(outcome: str) -> str:
        tracer.emit("attempt_end", wf=claim.workflow_id, epoch=claim.epoch, outcome=outcome)
        return outcome

    try:
        workflow_def = WORKFLOWS.get(claim.name)
        if workflow_def is None:
            store.fail(claim.workflow_id, claim.epoch, f"UnknownWorkflowError: no workflow named '{claim.name}' is registered")
            return ended("failed")

        execution = Execution(store, claim, is_fenced, save_now, tracer, estimator)
        execution.trace("attempt_start", workflow=claim.name, strategy=claim.strategy)
        token = _current_execution.set(execution)
        # A workflow run always starts outside any step, even if started from inside one (as tests do).
        step_token = _current_step_key.set(None)
        try:
            try:
                result = workflow_def.fn(*claim.input["args"], **claim.input["kwargs"])
                result = _as_json(result, f"workflow '{claim.name}'")
            except (FencedError, StoreUnavailableError):
                raise
            except NonDeterminismError as e:
                # The code no longer matches the journal, so we cannot trust it to undo anything.
                store.fail(claim.workflow_id, claim.epoch, f"{type(e).__name__}: {e}")
                return ended("failed")
            except Exception as e:
                message = f"{type(e).__name__}: {e}"
                for error in execution.compensate():
                    message += f"; compensation failed: {error}"
                store.fail(claim.workflow_id, claim.epoch, message)
                return ended("failed")
        finally:
            _current_step_key.reset(step_token)
            _current_execution.reset(token)

        store.complete(claim.workflow_id, claim.epoch, result)
        return ended("completed")
    except FencedError:
        return ended("fenced")
    except StoreUnavailableError:
        return ended("abandoned")
