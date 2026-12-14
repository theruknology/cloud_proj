"""Dependency-free local HTTP/SSE server for the demo dashboard."""
from __future__ import annotations

import json
import threading
import time
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse

from .service import DemoService

STATIC = Path(__file__).resolve().parent / "static"
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".ttf": "font/ttf",
    ".woff2": "font/woff2",
    ".json": "application/json",
}


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service: DemoService):
        self.service = service
        super().__init__(address, DashboardHandler)


class DashboardHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: DashboardServer

    def log_message(self, *args) -> None:
        pass

    def _json(self, body, status: int = 200) -> None:
        data = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _static(self, path: str) -> None:
        relative = unquote(path).lstrip("/") or "index.html"
        candidate = (STATIC / relative).resolve()
        if STATIC.resolve() not in candidate.parents and candidate != STATIC.resolve():
            self._json({"error": "Not found"}, 404)
            return
        if not candidate.is_file():
            self._json({"error": "Not found"}, 404)
            return
        data = candidate.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPES.get(candidate.suffix, "application/octet-stream"))
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache" if candidate.suffix in (".html", ".js", ".css") else "public, max-age=86400")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/state":
            self._json(self.server.service.snapshot())
        elif path == "/api/events":
            self._events()
        elif path == "/api/health":
            self._json({"ok": True})
        else:
            self._static(path)

    def _events(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        try:
            while True:
                payload = json.dumps(self.server.service.snapshot(), separators=(",", ":"))
                self.wfile.write(f"data: {payload}\n\n".encode())
                self.wfile.flush()
                time.sleep(0.25)
        except (BrokenPipeError, ConnectionResetError):
            return

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length > 16_384:
                raise ValueError("Request is too large")
            body = json.loads(self.rfile.read(length) or b"{}")
            service = self.server.service
            if path == "/api/prepare":
                accepted = service.prepare()
            elif path == "/api/run":
                accepted = service.start_run(
                    str(body.get("scenario") or "demo"),
                    str(body.get("strategy") or "adaptive"),
                    str(body.get("failure") or "crash"),
                    int(body.get("fail_step") or (9 if body.get("scenario") == "demo" else 6)),
                    float(body.get("db_delay_ms") or 0),
                )
            elif path == "/api/compare":
                accepted = service.start_compare(
                    str(body.get("failure") or "crash"), int(body.get("fail_step") or 6), float(body.get("db_delay_ms") or 0)
                )
            elif path == "/api/replay":
                accepted = service.start_replay()
            elif path == "/api/reset":
                service.reset()
                accepted = True
            else:
                self._json({"error": "Not found"}, 404)
                return
            if not accepted:
                self._json({"error": "Another demo action is still active", "state": service.snapshot()}, HTTPStatus.CONFLICT)
                return
            self._json({"accepted": True, "state": service.snapshot()}, HTTPStatus.ACCEPTED)
        except (ValueError, TypeError, json.JSONDecodeError) as error:
            self._json({"error": str(error)}, 400)
        except Exception as error:
            self._json({"error": str(error)}, 500)


def serve(host: str = "127.0.0.1", port: int = 57680, open_browser: bool = False) -> None:
    service = DemoService()
    server = DashboardServer((host, port), service)
    url = f"http://{host}:{port}"
    if open_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    print(f"Durable demo: {url}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
