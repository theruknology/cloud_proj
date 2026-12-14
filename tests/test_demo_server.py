"""Smoke-test the browser/API boundary without requiring Docker."""
import json
import threading
import urllib.error
import urllib.request

import pytest

from demo.server import DashboardServer
from demo.service import DemoService


@pytest.fixture
def http_server():
    server = DashboardServer(("127.0.0.1", 0), DemoService())
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_dashboard_and_health_are_served_locally(http_server):
    with urllib.request.urlopen(f"{http_server}/api/health") as response:
        assert json.load(response) == {"ok": True}
    with urllib.request.urlopen(f"{http_server}/") as response:
        html = response.read().decode()
        assert response.headers["Content-Type"].startswith("text/html")
        assert "DURABLE WORKFLOW RUNTIME" in html
        assert "STRATEGY LAB" in html
    with urllib.request.urlopen(f"{http_server}/api/state") as response:
        state = json.load(response)
        assert state["phase"] == "offline"
        assert state["config"]["workers"] == 6


def test_invalid_lab_control_is_a_clean_http_400(http_server):
    request = urllib.request.Request(
        f"{http_server}/api/run", data=json.dumps({"scenario": "lab", "failure": "partition"}).encode(),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    with pytest.raises(urllib.error.HTTPError) as caught:
        urllib.request.urlopen(request)
    assert caught.value.code == 400
    assert "crash and freeze" in caught.value.read().decode()


def test_missing_verified_recording_does_not_fabricate_a_replay(http_server, monkeypatch, tmp_path):
    import demo.service as service_module
    monkeypatch.setattr(service_module, "RECORDING_PATH", tmp_path / "absent.json")
    request = urllib.request.Request(f"{http_server}/api/replay", data=b"{}", method="POST")
    with pytest.raises(urllib.error.HTTPError) as caught:
        urllib.request.urlopen(request)
    assert caught.value.code == 400
    assert "No verified real run" in caught.value.read().decode()
