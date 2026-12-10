"""The same workloads on DBOS Transact, an open-source durable workflow library.

DBOS also keeps its state in Postgres and also checkpoints after every step,
so it is the closest existing system to our runtime's every-step strategy.
Each worker container is one DBOS executor, named after its hostname, taking
one workflow at a time from a shared queue (as our workers do).

    python -m baselines.dbos_app migrate            create the DBOS tables
    python -m baselines.dbos_app worker             run an executor
    python -m baselines.dbos_app submit '<json>'    enqueue workflows

Steps write the same trace events as our runtime, so the same metrics code
reads both.
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time

from dbos import DBOS, DBOSClient

from durable.mock_service import ServiceClient
from durable.trace import NoTracer, Tracer

QUEUE = "work"
HOST = socket.gethostname()
_tracer = None
_service = None


def tracer():
    global _tracer
    if _tracer is None:
        _tracer = Tracer(os.environ["TRACE_DIR"], HOST) if os.environ.get("TRACE_DIR") else NoTracer()
    return _tracer


def service() -> ServiceClient:
    global _service
    if _service is None:
        _service = ServiceClient(os.environ.get("MOCK_URL", "http://127.0.0.1:8080"))
    return _service


def emit(event: str, **fields) -> None:
    tracer().emit(event, wf=DBOS.workflow_id, epoch=0, **fields)   # the harness numbers the attempts afterwards


# -- chain ---------------------------------------------------------------------


@DBOS.step()
def compute(index: int, seconds: float, result_bytes: int):
    emit("step_start", step=index + 1, name="compute")
    started = time.perf_counter()
    time.sleep(seconds)
    emit("step_end", step=index + 1, name="compute", seconds=time.perf_counter() - started)
    return "x" * result_bytes if result_bytes else index


@DBOS.workflow(max_recovery_attempts=1000)
def chain(durations, result_bytes=0):
    emit("attempt_start", workflow="chain", strategy="dbos")
    for index, seconds in enumerate(durations):
        compute(index, seconds, result_bytes)
    emit("attempt_end", outcome="completed")
    return len(durations)


# -- orders ----------------------------------------------------------------------


@DBOS.step()
def order_step(number: int, name: str, operation, order_id, step_seconds: float):
    """One step of an order. `operation` is the outside call it makes, if any."""
    emit("step_start", step=number, name=name)
    started = time.perf_counter()
    time.sleep(step_seconds)
    receipt = None
    if operation:
        # The same idempotency key our runtime builds: workflow id and step number.
        receipt = service().call(operation, {"order_id": order_id}, key=f"{DBOS.workflow_id}:{number}")["receipt"]
    emit("step_end", step=number, name=name, seconds=time.perf_counter() - started)
    return receipt


@DBOS.workflow(max_recovery_attempts=1000)
def place_order(order_id, amount=30.0, step_seconds=0.0, fail_shipping=False):
    emit("attempt_start", workflow="place_order", strategy="dbos")
    order_step(1, "validate_order", None, order_id, step_seconds)
    order_step(2, "price_order", None, order_id, step_seconds)
    receipt = order_step(3, "charge_card", "charge", order_id, step_seconds)
    order_step(4, "reserve_stock", "reserve", order_id, step_seconds)
    tracking = order_step(5, "book_shipping", "ship", order_id, step_seconds)
    order_step(6, "send_email", "email", order_id, step_seconds)
    emit("attempt_end", outcome="completed")
    return {"order_id": order_id, "receipt": receipt, "tracking": tracking}


# -- entry points ------------------------------------------------------------------


def _launch(executor_id: str) -> None:
    DBOS(config={"name": "baseline", "system_database_url": os.environ["DBOS_URL"], "executor_id": executor_id, "log_level": "WARNING"})
    # One workflow at a time per executor and a 0.2 s poll: the same as our workers.
    DBOS.launch()
    DBOS.register_queue(QUEUE, worker_concurrency=1, polling_interval_sec=0.2)


def main(argv) -> None:
    command = argv[0]
    if command == "migrate":
        _launch("migrate")
        DBOS.destroy()
    elif command == "worker":
        _launch(HOST)
        threading.Event().wait()
    elif command == "submit":
        job = json.loads(argv[1])   # {"workflow": ..., "count": ..., "args": [...], "kwargs": {...}}
        client = DBOSClient(system_database_url=os.environ["DBOS_URL"])
        for i in range(job["count"]):
            client.enqueue({"queue_name": QUEUE, "workflow_name": job["workflow"], "workflow_id": f"wf-{i:05d}"},
                           *job["args"], **job["kwargs"])
        client.destroy()
    else:
        raise SystemExit(f"unknown command: {command}")


if __name__ == "__main__":
    main(sys.argv[1:])
