"""Part 10, for real: the system in containers, and a container being killed.

Slow (it builds an image and starts containers). Skip with: pytest -m "not docker"
"""
import os
import shutil
import subprocess
import time
from pathlib import Path

import psycopg
import pytest

from durable.mock_service import ServiceClient
from durable.store import Store

ROOT = Path(__file__).parent.parent
PROJECT = "durable-test"
PG_PORT, MOCK_PORT = "55433", "58081"
DSN = f"postgresql://postgres:durable@127.0.0.1:{PG_PORT}/durable"

pytestmark = pytest.mark.docker


def docker_is_running():
    return shutil.which("docker") is not None and subprocess.run(["docker", "info"], capture_output=True).returncode == 0


def compose(*args):
    env = {**os.environ, "PG_PORT": PG_PORT, "MOCK_PORT": MOCK_PORT, "LEASE": "2"}
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, *args], cwd=ROOT, env=env, capture_output=True, text=True
    )


def wait_until(condition, timeout, what):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except psycopg.Error:
            pass
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {what}")


@pytest.fixture(scope="module")
def stack():
    if not docker_is_running():
        pytest.skip("Docker is not running")
    compose("down", "-v", "--remove-orphans")
    up = compose("up", "-d", "--build", "--scale", "worker=2")
    assert up.returncode == 0, up.stderr
    try:
        def tables_exist():
            with psycopg.connect(DSN, connect_timeout=2) as conn:
                return conn.execute("SELECT to_regclass('workflows')").fetchone()[0] is not None

        wait_until(tables_exist, 60, "Postgres and the tables")
        store = Store(DSN)
        yield store
        store.close()
    finally:
        compose("down", "-v", "--remove-orphans")


def test_killing_a_worker_container_does_not_lose_or_repeat_the_order(stack):
    store = stack
    mock = ServiceClient(f"http://127.0.0.1:{MOCK_PORT}")
    mock.reset()
    store.submit("place_order", {"args": ["order-1"], "kwargs": {"step_seconds": 1.0}}, workflow_id="order-1")

    # Wait until some worker has charged the card, then kill that worker's container.
    wait_until(lambda: 3 in store.load_journal("order-1"), 30, "the charge step to be journaled")
    first_owner = store.get_workflow("order-1")["owner"]
    container_id = first_owner.rsplit("-", 1)[0]  # worker ids are <container hostname>-<pid>
    killed = subprocess.run(["docker", "kill", container_id], capture_output=True, text=True)
    assert killed.returncode == 0, killed.stderr

    wait_until(lambda: store.get_workflow("order-1")["status"] == "completed", 60, "the other worker to finish")

    wf = store.get_workflow("order-1")
    assert wf["epoch"] == 2                      # claimed twice
    assert wf["result"]["order_id"] == "order-1"
    assert mock.stats("charge")["effects"] == 1  # the customer was charged exactly once
    assert mock.stats()["duplicate_effects"] == 0
    for operation in ("reserve", "ship", "email"):
        assert mock.stats(operation)["effects"] == 1
