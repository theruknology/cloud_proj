"""The benchmark harness: runs one experiment configuration end to end.

For one RunConfig it starts fresh worker containers, submits the workflows,
injects failures on a seeded schedule, waits for the work to finish, and
writes a JSON file with the configuration and the measured metrics.
"""
from __future__ import annotations

import json
import os
import random
import shutil
import subprocess
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import psycopg

from .chaos import Docker, build_timeline, run_timeline
from .errors import StoreUnavailableError
from .metrics import compute_metrics
from .mock_service import ServiceClient
from .store import Store
from .trace import read_trace

ROOT = Path(__file__).parent.parent


@dataclass
class RunConfig:
    name: str                          # label for this configuration
    workflow: str                      # registered workflow name: chain, pipeline, place_order
    count: int                         # how many workflows to submit
    args: list = field(default_factory=list)
    kwargs: dict = field(default_factory=dict)
    strategy: str = "every_step"
    workers: int = 3
    lease_seconds: float = 5.0
    failure: str = "crash"             # crash, freeze, partition, preempt, burst
    mtbf: float | None = None          # average seconds between failures; None = no failures
    mtbf_schedule: list | None = None  # a changing rate instead: [[until_seconds, mtbf or None], ...]
    adaptive_window: float = 120.0     # seconds of failure history the adaptive policy looks at
    downtime: float = 3.0              # seconds a broken worker stays broken
    warning: float = 2.0               # preempt: seconds between the warning and the kill
    burst_size: int = 2
    fencing: bool = True
    mock_dedupe: bool = True           # does the mock service honour idempotency keys
    sync_commit: bool = True           # False: Postgres confirms a write before it reaches the disk
    db_delay_ms: float = 0.0           # delay added to each direction between the workers and Postgres
    external_db: bool = False          # use the database in DURABLE_EXTERNAL_DSN instead of the local one
    seed: int = 1
    timeout_seconds: float = 300.0


def external_dsn() -> str | None:
    """The managed database to use for `external_db` runs: DURABLE_EXTERNAL_DSN, or the first line of .neon_dsn."""
    value = os.environ.get("DURABLE_EXTERNAL_DSN")
    path = ROOT / ".neon_dsn"
    if not value and path.exists():
        value = path.read_text().strip().splitlines()[0].strip() if path.read_text().strip() else None
    return value or None


def compose_files(config: RunConfig) -> str:
    """Which compose files a run needs, in the form the COMPOSE_FILE variable takes."""
    files = ["docker-compose.yml"]
    if config.external_db:
        files.append("docker-compose.external.yml")
    elif config.db_delay_ms:
        files.append("docker-compose.delay.yml")
    return os.pathsep.join(files)


def compose_environment(config: RunConfig, run_id: str, pg_port: int, mock_port: int, trace_root) -> dict:
    """The variables the compose files read for this run."""
    return {
        "COMPOSE_FILE": compose_files(config),
        "DB_DELAY_MS": f"{config.db_delay_ms:g}",
        "EXTERNAL_DSN": (external_dsn() or "") if config.external_db else "",
        "PG_PORT": str(pg_port),
        "MOCK_PORT": str(mock_port),
        "LEASE": f"{config.lease_seconds:g}",
        "FENCING": "1" if config.fencing else "0",
        "MOCK_FLAGS": "" if config.mock_dedupe else "--no-dedupe",
        "SYNC_COMMIT": "on" if config.sync_commit else "off",
        "ADAPTIVE_WINDOW": f"{config.adaptive_window:g}",
        "TRACE_DIR": f"/trace/{run_id}",
        "TRACE_HOST_DIR": str(trace_root),
        "DURABLE_UID": str(os.getuid()),   # so trace files belong to us, not to root
        "DURABLE_GID": str(os.getgid()),
    }


def save_result(out_dir, run_id: str, config: RunConfig, metrics: dict, extra: dict | None = None) -> Path:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{run_id}.json"
    path.write_text(json.dumps({"run_id": run_id, "config": asdict(config), "metrics": metrics, **(extra or {})}, indent=2))
    return path


class Bench:
    """One compose project that experiments run in, one configuration after another."""

    def __init__(self, project: str = "durable-bench", pg_port: int = 55434, mock_port: int = 58082, trace_root=None):
        self.project = project
        self.pg_port = pg_port
        self.mock_port = mock_port
        self.trace_root = Path(trace_root or Path(tempfile.gettempdir()) / f"{project}-trace")
        self.trace_root.mkdir(parents=True, exist_ok=True)
        self.local_dsn = self.dsn = f"postgresql://postgres:durable@127.0.0.1:{pg_port}/durable"
        self._files = None   # the compose files the running containers were started with
        self.mock = ServiceClient(f"http://127.0.0.1:{mock_port}")
        self._env = compose_environment(RunConfig("idle", "chain", 0), "idle", pg_port, mock_port, self.trace_root)

    def _compose(self, *args, env=None, check=True) -> str:
        done = subprocess.run(
            ["docker", "compose", "-p", self.project, *args],
            cwd=ROOT, env={**os.environ, **(env or self._env)}, capture_output=True, text=True,
        )
        if check and done.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{done.stderr}")
        return done.stdout

    def build(self) -> None:
        self._compose("build")

    def down(self) -> None:
        self._compose("down", "-v", "--remove-orphans", check=False)

    def _wait_until_ready(self, timeout: float = 90.0) -> Store:
        deadline = time.monotonic() + timeout
        while True:
            try:
                with psycopg.connect(self.dsn, connect_timeout=10) as conn:
                    if conn.execute("SELECT to_regclass('workflows')").fetchone()[0] is not None:
                        self.mock.stats()
                        return Store(self.dsn)
            except (psycopg.Error, OSError):
                pass
            if time.monotonic() > deadline:
                raise RuntimeError("the containers did not become ready in time")
            time.sleep(0.3)

    def run(self, config: RunConfig, out_dir) -> dict:
        run_id = f"{config.name}-seed{config.seed}-{int(time.time() * 1000)}"
        env = compose_environment(config, run_id, self.pg_port, self.mock_port, self.trace_root)
        if config.external_db and not env["EXTERNAL_DSN"]:
            raise RuntimeError("external_db needs DURABLE_EXTERNAL_DSN or a .neon_dsn file")
        self.dsn = env["EXTERNAL_DSN"] or self.local_dsn
        if self._files not in (None, env["COMPOSE_FILE"]):
            self.down()      # a different set of services: start from nothing
        self._files = env["COMPOSE_FILE"]
        # New TRACE_DIR means new worker containers: every run starts with fresh workers.
        self._compose("up", "-d", "--scale", f"worker={config.workers}", env=env)
        store = self._wait_until_ready()
        try:
            store.reset()
            self.mock.reset()
            targets = self._compose("ps", "-q", "worker", env=env).split()

            for i in range(config.count):
                store.submit(
                    config.workflow, {"args": config.args, "kwargs": config.kwargs},
                    workflow_id=f"wf-{i:05d}", strategy=config.strategy,
                )

            chaos_log = self.trace_root / f"{run_id}.chaos.jsonl"
            events = build_timeline(
                random.Random(config.seed), config.timeout_seconds, config.mtbf_schedule or config.mtbf, targets, config.failure,
                downtime=config.downtime, warning=config.warning, burst_size=config.burst_size,
                network=f"{self.project}_default",
            )
            stop = threading.Event()
            chaos = threading.Thread(target=run_timeline, args=(events, Docker()), kwargs={"log_path": chaos_log, "stop": stop})
            chaos.start()
            try:
                timed_out = not self._wait_for_workflows(store, config.count, config.timeout_seconds)
            finally:
                stop.set()
                chaos.join()
                self._heal(targets)

            rows = self._retrying(store, store.list_workflows)
            trace = read_trace(self.trace_root / run_id)
            metrics = compute_metrics(rows, trace, self.mock.stats())
        finally:
            store.close()

        commands = [json.loads(line) for line in chaos_log.read_text().splitlines()] if chaos_log.exists() else []
        first_commands = {"kill", "pause", "network"}
        extra = {
            "timed_out": timed_out,
            # A failure's first command is a kill, a pause, a disconnect or a warning; the rest is its recovery.
            "failures_injected": sum(
                1 for c in commands
                if c["ok"] and c["command"][0] in first_commands and c["command"][:2] != ["network", "connect"]
                and not (c["kind"] == "preempt" and c["command"] == ["kill", c["target"]])
            ),
        }
        path = save_result(out_dir, run_id, config, metrics, extra)
        with open(Path(out_dir) / f"{run_id}.trace.jsonl", "w") as f:  # the raw events, kept beside the result
            for event in trace:
                f.write(json.dumps(event) + "\n")
        shutil.rmtree(self.trace_root / run_id, ignore_errors=True)
        return {"run_id": run_id, "config": asdict(config), "metrics": metrics, **extra}

    @staticmethod
    def _retrying(store: Store, call, attempts: int = 5):
        """The harness's own connection can be cut by a partition experiment; reconnect and try again."""
        for attempt in range(attempts):
            try:
                return call()
            except StoreUnavailableError:
                time.sleep(0.5)
                try:
                    store.reconnect()
                except StoreUnavailableError:
                    pass
        return call()

    def _wait_for_workflows(self, store: Store, count: int, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            done = self._retrying(store, store.count_by_status)
            if done.get("completed", 0) + done.get("failed", 0) >= count:
                return True
            time.sleep(0.25)
        return False

    @staticmethod
    def _heal(targets) -> None:
        """Undo whatever the chaos run left broken. Errors mean 'was not broken' and are ignored."""
        docker = Docker()
        for target in targets:
            for command in (["unpause", target], ["start", target]):
                try:
                    docker.run(command)
                except RuntimeError:
                    pass
