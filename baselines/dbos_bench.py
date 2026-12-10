"""Runs one benchmark configuration against DBOS, producing the same result file as durable.bench."""
from __future__ import annotations

import json
import os
import random
import shutil
import subprocess
import tempfile
import threading
import time
from dataclasses import asdict
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from durable.bench import Bench, RunConfig, save_result
from durable.chaos import Docker, build_timeline, run_timeline
from durable.metrics import compute_metrics
from durable.mock_service import ServiceClient
from durable.trace import read_trace

ROOT = Path(__file__).parent.parent
COMPOSE = Path(__file__).parent / "docker-compose.dbos.yml"
DONE = ("SUCCESS", "ERROR", "CANCELLED", "MAX_RECOVERY_ATTEMPTS_EXCEEDED")


def number_attempts(trace: list[dict]) -> list[dict]:
    """Give every event the attempt number ("epoch") of its workflow, as our runtime's traces have.

    DBOS does not number attempts, so they are counted here: each attempt_start
    of a workflow begins its next attempt, and a worker's later events for that
    workflow belong to the attempt that worker started.
    """
    attempts: dict[str, int] = {}
    current: dict[tuple[str, str], int] = {}
    for event in trace:
        workflow, worker = event.get("wf"), event.get("worker")
        if workflow is None:
            continue
        if event["event"] == "attempt_start":
            attempts[workflow] = attempts.get(workflow, 0) + 1
            current[(workflow, worker)] = attempts[workflow]
        event["epoch"] = current.get((workflow, worker), attempts.get(workflow, 1))
    return trace


class DbosBench:
    def __init__(self, project: str = "durable-dbos", pg_port: int = 55436, mock_port: int = 58084, trace_root=None):
        self.project, self.pg_port, self.mock_port = project, pg_port, mock_port
        self.trace_root = Path(trace_root or Path(tempfile.gettempdir()) / f"{project}-trace")
        self.trace_root.mkdir(parents=True, exist_ok=True)
        self.dsn = f"postgresql://postgres:durable@127.0.0.1:{pg_port}/durable"
        self.mock = ServiceClient(f"http://127.0.0.1:{mock_port}")

    def _env(self, run_id: str) -> dict:
        return {
            "PG_PORT": str(self.pg_port), "MOCK_PORT": str(self.mock_port), "TRACE_DIR": f"/trace/{run_id}",
            "TRACE_HOST_DIR": str(self.trace_root), "DURABLE_UID": str(os.getuid()), "DURABLE_GID": str(os.getgid()),
        }

    def _compose(self, *args, env=None, check=True) -> str:
        done = subprocess.run(
            ["docker", "compose", "-f", str(COMPOSE), "-p", self.project, *args],
            cwd=ROOT, env={**os.environ, **(env or self._env("idle"))}, capture_output=True, text=True,
        )
        if check and done.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{done.stderr}")
        return done.stdout

    def build(self) -> None:
        self._compose("build")

    def down(self) -> None:
        self._compose("down", "-v", "--remove-orphans", check=False)

    def _rows(self) -> list[dict]:
        with psycopg.connect(self.dsn, connect_timeout=2, row_factory=dict_row) as conn:
            return conn.execute(
                "SELECT workflow_uuid AS id, status, created_at, updated_at, completed_at FROM dbos.workflow_status WHERE queue_name = 'work'"
            ).fetchall()

    def _wait(self, check, timeout: float, what: str) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if check():
                    return True
            except (psycopg.Error, OSError):
                pass
            time.sleep(0.25)
        return False

    def run(self, config: RunConfig, out_dir) -> dict:
        run_id = f"{config.name}-seed{config.seed}-{int(time.time() * 1000)}"
        env = self._env(run_id)
        self.down()   # a fresh database every run: DBOS keeps its own tables
        (self.trace_root / run_id).mkdir(parents=True, exist_ok=True)
        self._compose("up", "-d", "--scale", f"worker={config.workers}", env=env)
        if not self._wait(lambda: self._rows() is not None and self.mock.stats() is not None, 90, "start"):
            raise RuntimeError("the DBOS containers did not become ready in time")
        time.sleep(2.0)   # let every executor finish launching before work arrives
        self.mock.reset()
        targets = self._compose("ps", "-q", "worker", env=env).split()

        job = {"workflow": config.workflow, "count": config.count, "args": config.args, "kwargs": config.kwargs}
        self._compose("run", "--rm", "-T", "submit", json.dumps(job), env=env)

        chaos_log = self.trace_root / f"{run_id}.chaos.jsonl"
        events = build_timeline(
            random.Random(config.seed), config.timeout_seconds, config.mtbf_schedule or config.mtbf, targets, config.failure,
            downtime=config.downtime, warning=config.warning, burst_size=config.burst_size, network=f"{self.project}_default",
        )
        stop = threading.Event()
        chaos = threading.Thread(target=run_timeline, args=(events, Docker()), kwargs={"log_path": chaos_log, "stop": stop})
        chaos.start()
        try:
            finished = lambda: sum(r["status"] in DONE for r in self._rows()) >= config.count
            timed_out = not self._wait(finished, config.timeout_seconds, "finish")
        finally:
            stop.set()
            chaos.join()
            Bench._heal(targets)

        rows = [
            {
                "id": r["id"], "epoch": 1,
                "status": {"SUCCESS": "completed", "ERROR": "failed"}.get(r["status"], "running"),
                "created_at": r["created_at"] / 1000, "finished_at": (r["completed_at"] or r["updated_at"]) / 1000,
            }
            for r in self._rows()
        ]
        trace = number_attempts(read_trace(self.trace_root / run_id))
        attempts = {}
        for e in trace:
            if e["event"] == "attempt_start":
                attempts[e["wf"]] = e["epoch"]
        for row in rows:
            row["epoch"] = attempts.get(row["id"], 1)
        metrics = compute_metrics(rows, trace, self.mock.stats())

        commands = [json.loads(line) for line in chaos_log.read_text().splitlines()] if chaos_log.exists() else []
        extra = {"timed_out": timed_out, "system": "dbos",
                 "failures_injected": sum(1 for c in commands if c["ok"] and c["command"][0] in ("kill", "pause"))}
        save_result(out_dir, run_id, config, metrics, extra)
        with open(Path(out_dir) / f"{run_id}.trace.jsonl", "w") as f:
            for event in trace:
                f.write(json.dumps(event) + "\n")
        shutil.rmtree(self.trace_root / run_id, ignore_errors=True)
        return {"run_id": run_id, "config": asdict(config), "metrics": metrics, **extra}
