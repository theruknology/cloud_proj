"""Part 11d, for real: one whole benchmark run in containers, with workers being killed."""
import json
import shutil
import subprocess

import pytest

from durable.bench import Bench, RunConfig

pytestmark = pytest.mark.docker


@pytest.fixture(scope="module")
def bench(tmp_path_factory):
    if shutil.which("docker") is None or subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        pytest.skip("Docker is not running")
    b = Bench(project="durable-benchtest", pg_port=55435, mock_port=58083, trace_root=tmp_path_factory.mktemp("trace"))
    b.build()
    yield b
    b.down()


def test_a_run_with_crashes_finishes_every_order_exactly_once(bench, tmp_path):
    config = RunConfig(
        name="smoke", workflow="place_order", args=["order"], kwargs={"step_seconds": 0.2},
        count=8, workers=3, lease_seconds=2, failure="crash", mtbf=2.0, downtime=1.0, seed=3, timeout_seconds=120,
    )

    result = bench.run(config, tmp_path)

    m = result["metrics"]
    assert result["timed_out"] is False
    assert (m["submitted"], m["completed"], m["unfinished"]) == (8, 8, 0)
    assert result["failures_injected"] >= 1
    assert m["takeovers"] >= 1               # at least one order was taken over after a kill
    assert m["duplicate_effects"] == 0       # and still nobody was charged twice
    assert m["executed_step_seconds"] > 0 and m["saves"] > 0
    saved = json.loads((tmp_path / f"{result['run_id']}.json").read_text())
    assert saved["metrics"]["completed"] == 8
    assert (tmp_path / f"{result['run_id']}.trace.jsonl").exists()
