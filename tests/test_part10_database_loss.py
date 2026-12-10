"""Part 10, continued: losing the database is not the same as a workflow failing.

During a network partition a worker cannot reach Postgres. It must not treat
that as a failed step (which would trigger refunds). It lets go of the
workflow, reconnects, and carries on.
"""
import psycopg
import pytest

from durable import step, workflow
from durable.errors import StoreUnavailableError
from durable.executor import run_claim, submit_workflow
from durable.worker import Worker

undone = []
cut_connections = None  # set by a test: called inside a step to cut the worker off


def refund(result):
    undone.append(result)


@step(idempotent=False, compensation=refund)
def charge():
    return "receipt"


@step
def lose_the_database():
    if cut_connections:
        cut_connections()
    return "done"


@workflow
def charge_then_lose_database():
    charge()
    return lose_the_database()


@step
def easy():
    return "easy"


@workflow
def easy_job():
    return easy()


def kill_other_connections(dsn):
    """What a partition looks like from the worker's side: its connections are dead."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid()")


def test_a_dead_connection_is_reported_as_store_unavailable(make_store, dsn):
    store = make_store()
    kill_other_connections(dsn)

    with pytest.raises(StoreUnavailableError):
        store.claim("worker-a", lease_seconds=10)


def test_a_store_can_reconnect(make_store, dsn):
    store = make_store()
    kill_other_connections(dsn)

    store.reconnect()

    assert store.claim("worker-a", lease_seconds=10) is None


def test_losing_the_database_abandons_the_workflow_without_undoing_anything(make_store, dsn):
    global cut_connections
    undone.clear()
    store, observer = make_store(), make_store()
    wf_id = submit_workflow(store, charge_then_lose_database)
    claim = store.claim("worker-a", lease_seconds=10)

    cut_connections = lambda: kill_other_connections(dsn)
    try:
        outcome = run_claim(store, claim)
    finally:
        cut_connections = None

    assert outcome == "abandoned"
    assert undone == []  # no refund: nothing was wrong with the order
    observer.reconnect()
    assert observer.get_workflow(wf_id)["status"] == "running"  # left for a takeover
    assert sorted(observer.load_journal(wf_id)) == [1]


def test_a_worker_recovers_after_losing_the_database(make_store, dsn):
    store = make_store()
    worker = Worker(dsn, "worker-a")
    try:
        kill_other_connections(dsn)
        assert worker.run_once() == "unavailable"  # noticed, and reconnected

        store.reconnect()
        wf_id = submit_workflow(store, easy_job)
        assert worker.run_once() == "completed"
    finally:
        worker.close()

    assert store.get_workflow(wf_id)["result"] == "easy"
