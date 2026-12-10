"""Part 11d: the benchmark harness. The small pieces here; one real run in test_part11_docker.py."""
import json
import threading

from durable.bench import RunConfig, compose_environment, save_result
from durable.chaos import Event, run_timeline
from durable.metrics import compute_metrics


def test_store_can_list_and_count_and_reset(store):
    store.submit("job", {}, workflow_id="a")
    store.submit("job", {}, workflow_id="b")
    claim = store.claim("worker-a", lease_seconds=10)
    store.append_journal(claim.workflow_id, claim.epoch, 1, "s", None)
    store.complete(claim.workflow_id, claim.epoch, None)

    assert store.count_by_status() == {"completed": 1, "pending": 1}
    rows = store.list_workflows()
    assert [(r["id"], r["status"], r["epoch"]) for r in rows] == [("a", "completed", 1), ("b", "pending", 0)]
    assert rows[0]["finished_at"] is not None

    store.reset()

    assert store.list_workflows() == []
    assert store.load_journal("a") == {}


def test_a_chaos_run_can_be_stopped_early():
    ran = []

    class Docker:
        def run(self, command):
            ran.append(command)

    stop = threading.Event()
    stop.set()
    events = [Event(0.0, ["kill", "w"], "crash", "w"), Event(3600.0, ["start", "w"], "crash", "w")]

    run_timeline(events, Docker(), stop=stop)  # returns at once instead of waiting an hour

    assert ran == []


def test_run_time_is_measured_from_the_first_claim_not_from_submission():
    rows = [{"id": "a", "created_at": 0.0, "finished_at": 10.0, "status": "completed", "epoch": 1}]
    trace = [{"t": 6.0, "worker": "w", "event": "attempt_start", "wf": "a", "epoch": 1}]

    m = compute_metrics(rows, trace)

    assert m["completion_seconds"]["mean"] == 10.0  # includes 6 s waiting in the queue
    assert m["run_seconds"]["mean"] == 4.0          # the time a worker actually spent on it


def test_run_config_becomes_the_environment_for_the_containers():
    config = RunConfig(name="q3", workflow="chain", args=[[1, 1]], count=5, lease_seconds=4, fencing=False, mock_dedupe=False)

    env = compose_environment(config, run_id="q3-1", pg_port=1, mock_port=2, trace_root="/tmp/t")

    assert env["LEASE"] == "4"
    assert env["FENCING"] == "0"
    assert env["MOCK_FLAGS"] == "--no-dedupe"
    assert env["TRACE_DIR"] == "/trace/q3-1"
    assert env["TRACE_HOST_DIR"] == "/tmp/t"
    assert (env["PG_PORT"], env["MOCK_PORT"]) == ("1", "2")


def test_defaults_keep_fencing_and_dedupe_on():
    env = compose_environment(RunConfig(name="x", workflow="chain", count=1), "x-1", 1, 2, "/tmp/t")

    assert env["FENCING"] == "1"
    assert env["MOCK_FLAGS"] == ""


def test_a_result_is_saved_with_its_configuration(tmp_path):
    config = RunConfig(name="q1", workflow="chain", args=[[1]], count=3, strategy="every_k:2", seed=7)

    path = save_result(tmp_path, "q1-7", config, {"completed": 3}, extra={"timed_out": False})

    saved = json.loads(path.read_text())
    assert path.name == "q1-7.json"
    assert saved["config"]["strategy"] == "every_k:2" and saved["config"]["seed"] == 7
    assert saved["metrics"] == {"completed": 3}
    assert saved["timed_out"] is False
