"""The worker: claims workflows, runs them, and heartbeats while it does.

Run one as a process with:

    python -m durable.worker --dsn postgresql://... --module my_workflows
"""
from __future__ import annotations

import argparse
import importlib
import os
import signal
import socket
import threading
import time

from .executor import run_claim
from .adaptive import Estimator
from .errors import StoreUnavailableError
from .store import Claim, Store
from .trace import NoTracer, Tracer


class Worker:
    def __init__(
        self,
        dsn: str,
        worker_id: str,
        lease_seconds: float = 10.0,
        heartbeat_seconds: float | None = None,
        poll_seconds: float = 0.5,
        trace_dir=None,
        fencing: bool = True,
        adaptive_window: float = 120.0,
    ):
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        # Three heartbeats per lease, so one lost heartbeat does not cost the lease.
        self.heartbeat_seconds = heartbeat_seconds if heartbeat_seconds is not None else lease_seconds / 3
        self.poll_seconds = poll_seconds
        # Set when this machine is warned it will be taken away (SIGTERM, as on a spot instance).
        self.preempted = threading.Event()
        self._tracer = Tracer(trace_dir, worker_id) if trace_dir else NoTracer()
        self._store = Store(dsn, fencing=fencing)
        # Heartbeats run on their own thread, so they get their own connection.
        self._heartbeat_store = Store(dsn, fencing=fencing)
        # Measurements for the adaptive strategy, kept across the workflows this worker runs.
        self.estimator = Estimator(failure_stats=self._store.failure_stats, window=adaptive_window)

    def close(self) -> None:
        self._store.close()
        self._heartbeat_store.close()
        self._tracer.close()

    def run_once(self) -> str | None:
        """Claim and run one workflow. Returns its outcome, or None if there was no work.

        Returns 'unavailable' if the database could not be reached; the worker
        has then tried to reconnect and can simply be asked again.
        """
        if self.preempted.is_set():
            return None  # about to be taken away: do not start anything new
        try:
            claim = self._store.claim(self.worker_id, self.lease_seconds)
        except StoreUnavailableError:
            self._reconnect()
            return "unavailable"
        if claim is None:
            return None
        done = threading.Event()
        fenced = threading.Event()
        heartbeat = threading.Thread(target=self._heartbeat, args=(claim, done, fenced), daemon=True)
        heartbeat.start()
        try:
            outcome = run_claim(
                self._store, claim, is_fenced=fenced.is_set, save_now=self.preempted.is_set,
                tracer=self._tracer, estimator=self.estimator,
            )
        finally:
            done.set()
            heartbeat.join()
        if outcome == "abandoned":
            self._reconnect()
        return outcome

    def _reconnect(self) -> None:
        for store in (self._store, self._heartbeat_store):
            try:
                store.reconnect()
            except StoreUnavailableError:
                pass  # still unreachable; the next attempt will try again

    def _heartbeat(self, claim: Claim, done: threading.Event, fenced: threading.Event) -> None:
        last_renewed = time.monotonic()
        while not done.wait(self.heartbeat_seconds):
            try:
                owned = self._heartbeat_store.renew_lease(claim.workflow_id, claim.epoch, self.lease_seconds)
            except StoreUnavailableError:
                # Cannot reach the database. Once a whole lease has passed without a
                # renewal, assume someone else has taken over and start no more steps.
                if time.monotonic() - last_renewed > self.lease_seconds:
                    fenced.set()
                    return
                try:
                    self._heartbeat_store.reconnect()
                except StoreUnavailableError:
                    pass
                continue
            if not owned:
                fenced.set()  # someone else owns the workflow now
                return
            last_renewed = time.monotonic()

    def run_forever(self, stop: threading.Event | None = None) -> None:
        while stop is None or not stop.is_set():
            if self.run_once() in (None, "unavailable"):
                time.sleep(self.poll_seconds)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Run a durable workflow worker.")
    parser.add_argument("--dsn", default=os.environ.get("DURABLE_DSN"), help="Postgres connection string")
    parser.add_argument("--id", default=f"{socket.gethostname()}-{os.getpid()}", help="name of this worker")
    parser.add_argument("--module", action="append", default=[], help="module that defines workflows (repeatable)")
    parser.add_argument("--lease", type=float, default=10.0, help="lease length in seconds")
    parser.add_argument("--trace-dir", default=os.environ.get("DURABLE_TRACE_DIR"), help="write a trace file here")
    parser.add_argument(
        "--no-fencing", action="store_true", default=os.environ.get("DURABLE_FENCING") == "0",
        help="experiments only: drop the epoch checks",
    )
    parser.add_argument("--poll", type=float, default=0.5, help="seconds to wait when there is no work")
    parser.add_argument("--window", type=float, default=120.0, help="adaptive: seconds of failure history to look at")
    args = parser.parse_args(argv)
    if not args.dsn:
        parser.error("give --dsn or set DURABLE_DSN")

    for module in args.module:
        importlib.import_module(module)  # importing registers its @workflow functions

    worker = Worker(
        args.dsn, args.id, lease_seconds=args.lease, poll_seconds=args.poll,
        trace_dir=args.trace_dir or None, fencing=not args.no_fencing, adaptive_window=args.window,
    )
    # A preemption warning: save progress after every step from now on, and take no new work.
    signal.signal(signal.SIGTERM, lambda signum, frame: worker.preempted.set())
    try:
        worker.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        worker.close()


if __name__ == "__main__":
    main()
