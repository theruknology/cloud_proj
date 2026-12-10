"""A stand-in for outside services (payment, stock, email) used in experiments.

It does no real work. It counts every call, and it honours idempotency keys:
a repeated call with a key it has seen returns the original answer and has
no second effect. Start it with dedupe off to see what happens without keys.

Run it as a process with:

    python -m durable.mock_service --port 8080
"""
from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.request
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .api import current_step_key

STAT_NAMES = ("calls", "effects", "duplicate_attempts", "duplicate_effects")


class MockService:
    def __init__(self, dedupe: bool = True, latency_seconds: float = 0.0):
        self.dedupe = dedupe
        self.latency_seconds = latency_seconds
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        with self._lock:
            self._responses: dict[tuple[str, str], dict] = {}   # (operation, key) -> first answer
            self._stats: dict[str, Counter] = {}                # operation -> counters
            self._next_receipt = 1

    def call(self, operation: str, key: str, payload: Any) -> dict:
        if not key:
            raise ValueError("a call needs an idempotency key")
        if self.latency_seconds:
            time.sleep(self.latency_seconds)  # pretend to work
        with self._lock:
            stats = self._stats.setdefault(operation, Counter())
            stats["calls"] += 1
            seen = (operation, key) in self._responses
            if seen:
                stats["duplicate_attempts"] += 1
                if self.dedupe:
                    return self._responses[(operation, key)]
                stats["duplicate_effects"] += 1  # the harm idempotency keys exist to prevent
            stats["effects"] += 1
            response = {"operation": operation, "key": key, "payload": payload, "receipt": self._next_receipt}
            self._next_receipt += 1
            self._responses.setdefault((operation, key), response)
            return response

    def stats(self, operation: str | None = None) -> dict:
        with self._lock:
            counters = [self._stats.get(operation, Counter())] if operation else list(self._stats.values())
            return {name: sum(c[name] for c in counters) for name in STAT_NAMES}


class _Handler(BaseHTTPRequestHandler):
    service: MockService

    def _reply(self, status: int, body: Any) -> None:
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/stats":
            self._reply(200, self.service.stats())
        elif self.path.startswith("/stats/"):
            self._reply(200, self.service.stats(self.path.removeprefix("/stats/")))
        else:
            self._reply(404, {"error": "not found"})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        if self.path == "/call":
            try:
                self._reply(200, self.service.call(body["operation"], body.get("key", ""), body.get("payload")))
            except (KeyError, ValueError) as e:
                self._reply(400, {"error": str(e)})
        elif self.path == "/reset":
            self.service.reset()
            self._reply(200, {})
        else:
            self._reply(404, {"error": "not found"})

    def log_message(self, *args):  # keep test and experiment output quiet
        pass


def serve(service: MockService, host: str = "127.0.0.1", port: int = 8080) -> ThreadingHTTPServer:
    """Start serving in a background thread. Call .shutdown() on the result to stop."""
    handler = type("Handler", (_Handler,), {"service": service})
    httpd = ThreadingHTTPServer((host, port), handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


class ServiceClient:
    """What a step uses to call the mock service."""

    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, path: str, body: Any = None) -> Any:
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.base_url + path, data=data, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            return json.loads(response.read())

    def call(self, operation: str, payload: Any = None, key: str | None = None) -> dict:
        """Call the service. Inside a step the idempotency key is filled in automatically."""
        key = key or current_step_key()
        if not key:
            raise ValueError("outside a workflow step, pass key= explicitly")
        return self._request("/call", {"operation": operation, "key": key, "payload": payload})

    def stats(self, operation: str | None = None) -> dict:
        return self._request(f"/stats/{operation}" if operation else "/stats")

    def reset(self) -> None:
        self._request("/reset", {})


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Run the mock outside service.")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--no-dedupe", action="store_true", help="ignore idempotency keys")
    parser.add_argument("--latency", type=float, default=0.0, help="seconds each call takes")
    args = parser.parse_args(argv)
    httpd = serve(MockService(dedupe=not args.no_dedupe, latency_seconds=args.latency), args.host, args.port)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        httpd.shutdown()


if __name__ == "__main__":
    main()
