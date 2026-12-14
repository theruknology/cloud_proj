"""Live Docker/Postgres control and recorded-run playback for the web demo."""
from __future__ import annotations

import copy
import json
import os
import shutil
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from durable.store import Store, StoreUnavailableError
from durable.trace import read_trace

from .state import adaptive_policy, measured_metrics, progress, run_phase, workflow_events

ROOT = Path(__file__).resolve().parent.parent
RECORDING_PATH = Path(__file__).resolve().parent / "recordings" / "verified-run.json"
STRATEGIES = ("adaptive", "every_step", "every_k:4", "restart")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return value.isoformat()


class RunStopped(Exception):
    pass


class ComposeStack:
    """The demo owns only the durable-demo Compose project."""

    def __init__(self, trace_root: Path | None = None):
        self.project = "durable-demo"
        # Docker Desktop/Windows may reserve parts of the 55xxx ephemeral range.
        self.pg_port = 58440
        self.mock_port = 58084
        # Keep traces in a user-owned location. /tmp/opencode may be root-owned
        # on Docker Desktop/WSL systems and is an agent detail, not an app dependency.
        self.trace_root = trace_root or Path.home() / ".cache" / "durable-demo" / "traces"
        self.trace_dir = self.trace_root / "live"
        self.dsn = f"postgresql://postgres:durable@127.0.0.1:{self.pg_port}/durable"
        self.db_delay_ms = 0.0

    @property
    def environment(self) -> dict[str, str]:
        compose_files = ["docker-compose.yml"]
        if self.db_delay_ms:
            compose_files.append("docker-compose.delay.yml")
        return {
            **os.environ,
            "COMPOSE_FILE": os.pathsep.join(compose_files),
            "DB_DELAY_MS": f"{self.db_delay_ms:g}",
            "PG_PORT": str(self.pg_port),
            "MOCK_PORT": str(self.mock_port),
            "LEASE": "2",
            "POLL": "0.1",
            "TRACE_DIR": "/trace/live",
            "TRACE_HOST_DIR": str(self.trace_root),
            "DURABLE_UID": str(os.getuid()),
            "DURABLE_GID": str(os.getgid()),
            "ADAPTIVE_WINDOW": "120",
            "FENCING": "1",
        }

    def _run(self, arguments: list[str], timeout: float = 120, check: bool = True) -> subprocess.CompletedProcess:
        done = subprocess.run(arguments, cwd=ROOT, env=self.environment, capture_output=True, text=True, timeout=timeout)
        if check and done.returncode != 0:
            detail = (done.stderr or done.stdout).strip()
            raise RuntimeError(detail or f"Command failed: {' '.join(arguments)}")
        return done

    def compose(self, *arguments: str, timeout: float = 120, check: bool = True) -> subprocess.CompletedProcess:
        return self._run(["docker", "compose", "-p", self.project, *arguments], timeout, check)

    def assert_docker(self) -> None:
        if shutil.which("docker") is None:
            raise RuntimeError("Docker is not installed or is not on PATH. The verified-run replay remains available.")
        done = subprocess.run(["docker", "info"], capture_output=True, text=True, timeout=15)
        if done.returncode != 0:
            raise RuntimeError("Docker is installed but its daemon is not running. Start Docker, then press Reset.")

    def prepare(self, db_delay_ms: float = 0) -> None:
        self.db_delay_ms = float(db_delay_ms)
        self.assert_docker()
        self.compose("down", "--timeout", "1", "-v", "--remove-orphans", check=False)
        shutil.rmtree(self.trace_dir, ignore_errors=True)
        self.trace_dir.mkdir(parents=True, exist_ok=True)
        # Compose builds durable-runtime:dev only when it is absent. Preparation is
        # deliberately separate from the timed run and its status is visible in the UI.
        self.compose("up", "-d", "--scale", "worker=6", "--remove-orphans", timeout=240)
        deadline = time.monotonic() + 75
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                store = Store(self.dsn)
                try:
                    store.count_by_status()
                    workers = self.workers()
                    if len(workers) == 6 and all(worker["status"] == "running" for worker in workers):
                        return
                finally:
                    store.close()
            except Exception as error:  # Postgres and workers can come up in either order.
                last_error = error
                time.sleep(0.25)
        raise RuntimeError(f"The demo stack did not become ready: {last_error}")

    def workers(self) -> list[dict[str, str]]:
        ids = self.compose("ps", "--all", "-q", "worker").stdout.split()
        if not ids:
            return []
        format_string = "{{.Id}}|{{.Name}}|{{.Config.Hostname}}|{{.State.Status}}"
        result = self._run(["docker", "inspect", "--format", format_string, *ids], timeout=20)
        workers = []
        for line in result.stdout.splitlines():
            container, name, hostname, status = line.split("|", 3)
            workers.append({"container": container, "name": name.lstrip("/"), "hostname": hostname, "status": status})
        workers.sort(key=lambda worker: worker["name"])
        return workers

    def submit(self, store: Store, workflow_id: str, strategy: str, durations: list[float]) -> None:
        store.submit("chain", {"args": [durations], "kwargs": {}}, workflow_id=workflow_id, strategy=strategy)

    def inject_crash(self, container: str) -> None:
        self._run(["docker", "kill", container], timeout=20)

    def inject_freeze(self, container: str) -> None:
        self._run(["docker", "pause", container], timeout=20)

    def unfreeze(self, container: str) -> None:
        self._run(["docker", "unpause", container], timeout=20, check=False)


class DemoService:
    def __init__(self, stack: ComposeStack | None = None):
        self.stack = stack or ComposeStack()
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.phase = "offline"
        self.mode = "live"
        self.ready = False
        self.busy = False
        self.message = "Preparing the isolated demo stack…"
        self.docker = {"available": shutil.which("docker") is not None, "message": "Not checked yet"}
        self.run: dict[str, Any] | None = None
        self.comparison: list[dict[str, Any]] = []
        self.recorded_at: str | None = None
        self.config = {
            "workers": 6,
            "lease_seconds": 2,
            "demo_steps": 30,
            "lab_steps": 12,
            "demo_step_seconds": 0.6,
            "lab_step_seconds": 0.4,
        }
        recording = self._read_recording()
        if recording:
            self.recorded_at = recording.get("created_at")

    # -- snapshots ---------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            replay_available = RECORDING_PATH.exists()
            return {
                "phase": self.phase,
                "mode": self.mode,
                "ready": self.ready,
                "busy": self.busy,
                "can_run": self.ready and not self.busy and self.mode == "live",
                "message": self.message,
                "docker": copy.deepcopy(self.docker),
                "replay_available": replay_available,
                "recorded_at": self.recorded_at,
                "run": copy.deepcopy(self.run),
                "comparison": copy.deepcopy(self.comparison),
                "config": copy.deepcopy(self.config),
            }

    # -- background action management -------------------------------------
    def _launch(self, target: Callable[[], None]) -> bool:
        with self.lock:
            if self.busy:
                return False
            self.busy = True
            self.stop_event.clear()
            self.thread = threading.Thread(target=self._background, args=(target,), daemon=True)
            self.thread.start()
            return True

    def _background(self, target: Callable[[], None]) -> None:
        try:
            target()
        except RunStopped:
            with self.lock:
                self.message = "Run stopped. Resetting is safe."
        except Exception as error:
            with self.lock:
                self.phase = "error"
                self.ready = False
                self.message = str(error)
                self.docker["message"] = str(error)
                if self.run is not None:
                    self.run["error"] = str(error)
                    self.run["phase"] = "error"
                    self.run["finished_wall"] = time.time()
        finally:
            with self.lock:
                self.busy = False

    def prepare(self) -> bool:
        return self._launch(self._prepare_action)

    def _prepare_action(self) -> None:
        with self.lock:
            self.mode = "live"
            self.phase = "preparing"
            self.ready = False
            self.run = None
            self.comparison = []
            self.message = "Starting six workers and PostgreSQL. Images build only if missing…"
            self.docker = {"available": True, "message": "Checking Docker"}
        self.stack.prepare()
        with self.lock:
            self.phase = "ready"
            self.ready = True
            self.message = "Ready. One click runs the complete recovery scenario."
            self.docker = {"available": True, "message": "Docker and PostgreSQL ready"}

    def reset(self) -> None:
        """Stop the active action, then prepare afresh without a terminal."""
        self.stop_event.set()
        previous = self.thread

        def stop_then_prepare() -> None:
            if previous and previous.is_alive() and previous is not threading.current_thread():
                previous.join(timeout=20)
            self._launch(self._prepare_action)

        threading.Thread(target=stop_then_prepare, daemon=True).start()

    # -- scenario entry points ---------------------------------------------
    def start_run(self, scenario: str, strategy: str = "adaptive", failure: str = "crash", fail_step: int = 9, db_delay_ms: float = 0) -> bool:
        if scenario == "demo":
            config = {"scenario": "demo", "strategy": "adaptive", "failure": "crash", "fail_step": 9, "db_delay_ms": 0}
        else:
            if strategy not in STRATEGIES:
                raise ValueError("Unknown recovery strategy")
            if failure not in ("crash", "freeze"):
                raise ValueError("The reliable lab exposes crash and freeze failures")
            if not 2 <= int(fail_step) <= 11:
                raise ValueError("Failure step must be between 2 and 11")
            if float(db_delay_ms) not in (0, 5):
                raise ValueError("Database delay must be local or 5 ms per direction")
            config = {"scenario": "lab", "strategy": strategy, "failure": failure, "fail_step": int(fail_step), "db_delay_ms": float(db_delay_ms)}
        return self._launch(lambda: self._single_action(config))

    def _single_action(self, config: dict) -> None:
        with self.lock:
            self.mode = "live"
            self.comparison = []
        self._execute_one(config)

    def start_compare(self, failure: str, fail_step: int, db_delay_ms: float = 0) -> bool:
        if failure not in ("crash", "freeze"):
            raise ValueError("Choose crash or freeze")
        if not 2 <= int(fail_step) <= 11:
            raise ValueError("Failure step must be between 2 and 11")
        if float(db_delay_ms) not in (0, 5):
            raise ValueError("Database delay must be local or 5 ms per direction")
        return self._launch(lambda: self._compare_action(failure, int(fail_step), float(db_delay_ms)))

    def _compare_action(self, failure: str, fail_step: int, db_delay_ms: float = 0) -> None:
        with self.lock:
            self.mode = "live"
            self.comparison = [
                {"strategy": strategy, "status": "queued", "metrics": {}, "run_id": None, "error": None}
                for strategy in STRATEGIES
            ]
        for index, strategy in enumerate(STRATEGIES):
            if self.stop_event.is_set():
                raise RunStopped()
            with self.lock:
                self.comparison[index]["status"] = "running"
            try:
                self._execute_one(
                    {"scenario": "lab", "strategy": strategy, "failure": failure, "fail_step": fail_step, "db_delay_ms": db_delay_ms},
                    comparison_index=index,
                )
            except RunStopped:
                raise
            except Exception as error:
                with self.lock:
                    self.comparison[index].update(status="error", error=str(error))
                    for remaining in self.comparison[index + 1:]:
                        remaining["status"] = "skipped"
                # Do not repeatedly retry a broken Docker/Postgres stack once per
                # strategy. Preserve the partial measurements and surface the fault.
                raise RuntimeError(f"Comparison stopped at {strategy}: {error}") from error
        with self.lock:
            self.phase = "completed"
            self.ready = True
            self.message = "Comparison complete."

    # -- live execution ----------------------------------------------------
    def _execute_one(self, config: dict, comparison_index: int | None = None) -> None:
        scenario = config["scenario"]
        total_steps = self.config["demo_steps"] if scenario == "demo" else self.config["lab_steps"]
        step_seconds = self.config["demo_step_seconds"] if scenario == "demo" else self.config["lab_step_seconds"]
        workflow_id = f"demo-{int(time.time() * 1000)}"
        timeout = 29 if scenario == "demo" else 35
        with self.lock:
            self.phase = "running"
            self.ready = False
            self.run = None
            self.message = "Resetting the isolated stack for a clean measured run…"
        self.stack.prepare(config.get("db_delay_ms", 0))
        store = Store(self.stack.dsn)
        injected = False
        injected_at: float | None = None
        failure_container: str | None = None
        takeover_announced = False
        record_zero = time.time()
        frames: list[dict] = []
        last_frame = 0.0
        mtbf = 120.0
        last_failure_stats = 0.0
        injected_events: list[dict] = []
        started_wall = time.time()
        try:
            self.stack.submit(store, workflow_id, config["strategy"], [step_seconds] * total_steps)
            with self.lock:
                self.message = "Workflow submitted. Waiting for real execution events…"
            deadline = time.monotonic() + timeout
            while True:
                if self.stop_event.is_set():
                    raise RunStopped()
                if time.monotonic() > deadline:
                    raise RuntimeError(f"The live run exceeded its {timeout}-second safety timeout. Reset and try the verified replay.")
                now = time.time()
                trace = read_trace(self.stack.trace_dir)
                workflow = store.get_workflow(workflow_id)
                workers = self.stack.workers()
                events = workflow_events(trace, workflow_id)

                if not injected:
                    trigger = next(
                        (event for event in events if event.get("event") == "step_start" and event.get("step") == config["fail_step"]),
                        None,
                    )
                    if trigger and now >= float(trigger["t"]) + step_seconds * 0.4:
                        owner = (workflow or {}).get("owner") or trigger.get("worker")
                        match = next((worker for worker in workers if owner and owner.startswith(worker["hostname"])), None)
                        if not match:
                            raise RuntimeError("Could not map the workflow owner to its Docker container")
                        failure_container = match["container"]
                        if config["failure"] == "crash":
                            self.stack.inject_crash(failure_container)
                            message = f"SIGKILL sent to the actual owner at step {config['fail_step']}"
                        else:
                            self.stack.inject_freeze(failure_container)
                            message = f"Owner paused for 3 seconds at step {config['fail_step']}"
                        injected = True
                        injected_at = now
                        injected_events.append({
                            "t": now, "event": "injected", "kind": config["failure"],
                            "target": match["name"], "step": config["fail_step"], "message": message,
                        })
                        with self.lock:
                            self.message = message

                if injected and config["failure"] == "freeze" and failure_container and injected_at:
                    if now - injected_at >= 3:
                        self.stack.unfreeze(failure_container)
                        if not any(event.get("event") == "unfrozen" for event in injected_events):
                            injected_events.append({
                                "t": now, "event": "unfrozen", "target": failure_container,
                                "message": "Original worker resumed; fencing rejects stale ownership",
                            })
                        failure_container = None

                if workflow and int(workflow.get("epoch") or 0) > 1 and not takeover_announced:
                    takeover_announced = True
                    injected_events.append({
                        "t": now, "event": "takeover", "message": f"Lease claimed by {workflow.get('owner')}; epoch {workflow['epoch']}",
                    })

                if now - last_failure_stats >= 1:
                    try:
                        takeovers, running_seconds = store.failure_stats(120)
                        mtbf = (running_seconds + 120.0) / (takeovers + 1)
                        last_failure_stats = now
                    except StoreUnavailableError:
                        pass

                run = self._build_run(
                    workflow, trace, workers, config, total_steps, injected, injected_events,
                    mtbf, started_wall, None,
                )
                with self.lock:
                    self.run = run
                    self.phase = "running"
                    if workflow and workflow.get("status") == "running":
                        if run["phase"] == "waiting_lease":
                            self.message = "Heartbeats stopped. Waiting for the real lease to expire…"
                        elif run["phase"] == "recovering":
                            self.message = "New owner is replaying the journal and continuing unfinished work…"
                        else:
                            self.message = "Adaptive policy executing; journal writes are durable progress."

                if scenario == "demo" and now - last_frame >= 0.2:
                    frames.append({"at": now - record_zero, "message": self.message, "run": copy.deepcopy(run)})
                    last_frame = now

                if workflow and workflow.get("status") in ("completed", "failed"):
                    # Give the final attempt_end line one loop to reach the trace file.
                    time.sleep(0.06)
                    trace = read_trace(self.stack.trace_dir)
                    workflow = store.get_workflow(workflow_id)
                    finished_wall = time.time()
                    run = self._build_run(
                        workflow, trace, self.stack.workers(), config, total_steps, injected,
                        injected_events, mtbf, started_wall, finished_wall,
                    )
                    with self.lock:
                        self.run = run
                        self.ready = workflow.get("status") == "completed"
                        self.phase = "completed" if workflow.get("status") == "completed" else "error"
                        self.message = "Measured run complete." if self.ready else "Workflow failed; see the event trace."
                    if self.ready and (not injected or not takeover_announced):
                        raise RuntimeError("The workflow finished before the intended failure and takeover; no success was recorded")
                    if scenario == "demo" and self.ready and injected and takeover_announced:
                        frames.append({"at": finished_wall - record_zero, "message": self.message, "run": copy.deepcopy(run)})
                        self._write_recording(record_zero, frames)
                    if comparison_index is not None:
                        with self.lock:
                            self.comparison[comparison_index].update(
                                status="completed" if self.ready else "error",
                                metrics=copy.deepcopy(run["metrics"]), run_id=workflow_id,
                                error=run.get("error"),
                            )
                    if not self.ready:
                        raise RuntimeError("The workflow failed during the live demo")
                    return
                time.sleep(0.08)
        finally:
            if failure_container and config["failure"] == "freeze":
                self.stack.unfreeze(failure_container)
            store.close()

    def _build_run(
        self, workflow, trace, workers, config, total_steps, injected, injected_events,
        mtbf, started_wall, finished_wall,
    ) -> dict[str, Any]:
        workflow_id = workflow["id"] if workflow else "pending"
        events = workflow_events(trace, workflow_id) if workflow else []
        progress_state = progress(trace, workflow_id) if workflow else {
            "completed_steps": [], "replayed_steps": [], "interrupted_steps": [], "active_steps": [],
            "saved_steps_reexecuted": 0, "unsaved_seconds": 0,
        }
        active_by_worker = {item["worker"]: item for item in progress_state["active_steps"]}
        worker_view = []
        for index, worker in enumerate(workers, 1):
            # The container runs one Python worker as PID 1.
            worker_id = f"{worker['hostname']}-1"
            active = active_by_worker.get(worker_id)
            worker_view.append({
                "id": worker_id, "label": f"worker-{index:02d}", "hostname": worker["hostname"],
                "container": worker["container"], "status": worker["status"],
                "activity": "executing" if active else ("killed" if worker["status"] != "running" else "idle"),
                "step": active["step"] if active else None, "epoch": active["epoch"] if active else None,
            })
        # Journal contents are derived from save events here; the workflow row is
        # authoritative for completion/ownership and the trace is authoritative for steps.
        journal_steps = self._journal_from_trace(trace, workflow_id) if workflow else []
        metrics = measured_metrics(workflow, trace) if workflow else {}
        metrics["replayed_steps_count"] = len(progress_state["replayed_steps"])
        metrics["saved_steps_reexecuted"] = progress_state["saved_steps_reexecuted"]
        policy = None
        if config["strategy"] == "adaptive" and workflow:
            policy = adaptive_policy(
                trace, workflow_id, workflow.get("owner"), mtbf, progress_state["unsaved_seconds"]
            )
        return {
            "id": workflow_id,
            "scenario": config["scenario"], "strategy": config["strategy"], "failure": config["failure"],
            "fail_step": config["fail_step"], "total_steps": total_steps,
            "db_delay_ms": float(config.get("db_delay_ms", 0)),
            "phase": run_phase(workflow, injected, workflow.get("error") if workflow else None),
            "status": workflow.get("status") if workflow else "pending",
            "owner": workflow.get("owner") if workflow else None,
            "epoch": int(workflow.get("epoch") or 0) if workflow else 0,
            "lease_expires_at": iso(workflow.get("lease_expires_at")) if workflow else None,
            "server_time": iso(utcnow()),
            "journal_steps": journal_steps,
            "completed_steps": progress_state["completed_steps"],
            "replayed_steps": progress_state["replayed_steps"],
            "interrupted_steps": progress_state["interrupted_steps"],
            "active_steps": progress_state["active_steps"],
            "workers": worker_view,
            "events": events[-100:],
            "injected_events": injected_events[-20:],
            "metrics": metrics,
            "policy": policy,
            "saved_steps_reexecuted": progress_state["saved_steps_reexecuted"],
            "started_wall": started_wall,
            "finished_wall": finished_wall,
            "result": workflow.get("result") if workflow else None,
            "error": (workflow.get("error") if workflow else None),
        }

    @staticmethod
    def _journal_from_trace(trace: list[dict], workflow_id: str) -> list[int]:
        durable: set[int] = set()
        pending: dict[int, list[int]] = {}
        for event in workflow_events(trace, workflow_id):
            epoch = int(event.get("epoch") or 0)
            pending.setdefault(epoch, [])
            if event.get("event") == "step_end":
                pending[epoch].append(int(event["step"]))
            elif event.get("event") == "save":
                durable.update(pending[epoch])
                pending[epoch].clear()
        return sorted(durable)

    # -- verified recording ------------------------------------------------
    def _write_recording(self, started: float, frames: list[dict]) -> None:
        RECORDING_PATH.parent.mkdir(parents=True, exist_ok=True)
        created_at = iso(utcnow())
        payload = {"version": 1, "created_at": created_at, "kind": "real-docker-run", "frames": frames}
        temporary = RECORDING_PATH.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, separators=(",", ":")))
        temporary.replace(RECORDING_PATH)
        with self.lock:
            self.recorded_at = created_at

    @staticmethod
    def _read_recording() -> dict | None:
        try:
            data = json.loads(RECORDING_PATH.read_text())
            if data.get("version") == 1 and data.get("kind") == "real-docker-run" and data.get("frames"):
                return data
        except (OSError, ValueError):
            pass
        return None

    def start_replay(self) -> bool:
        recording = self._read_recording()
        if not recording:
            raise ValueError("No verified real run has been recorded yet")
        return self._launch(lambda: self._replay_action(recording))

    def _replay_action(self, recording: dict) -> None:
        frames = recording["frames"]
        with self.lock:
            self.mode = "replay"
            self.phase = "replay"
            self.ready = False
            self.comparison = []
            self.message = "Replaying a recorded real Docker execution; no new failure is injected."
        zero = time.monotonic()
        for frame in frames:
            wait = float(frame["at"]) - (time.monotonic() - zero)
            if self.stop_event.wait(max(wait, 0)):
                raise RunStopped()
            with self.lock:
                self.run = copy.deepcopy(frame["run"])
                self.message = frame.get("message") or self.message
        with self.lock:
            self.phase = "completed"
            self.message = f"Replay complete. Recorded real run: {recording.get('created_at')}"
        # Keep the final measured frame visible. A new live run or Reset leaves replay mode.
