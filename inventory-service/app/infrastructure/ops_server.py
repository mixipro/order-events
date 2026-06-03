"""Small ops HTTP server for the worker (health + metrics).

The worker is a synchronous poll loop with no event loop, so we run a thin
http.server in a background thread to expose /healthz, /readyz and /metrics
without pulling in all of FastAPI just for three endpoints.
"""
from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.core.logging import get_logger

log = get_logger("inventory.ops")


class _State:
    ready = False


def _make_handler(state: _State):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # silence default stderr noise
            return

        def _send(self, code: int, body: bytes, ctype: str):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            # Allow the ops dashboard (served from file:// or another origin)
            # to read these endpoints from the browser.
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/healthz":
                self._send(200, b'{"status":"ok"}', "application/json")
            elif self.path == "/readyz":
                if state.ready:
                    self._send(200, b'{"status":"ok"}', "application/json")
                else:
                    self._send(503, b'{"status":"starting"}', "application/json")
            elif self.path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            else:
                self._send(404, b'{"error":"not_found"}', "application/json")

    return Handler


class OpsServer:
    def __init__(self, port: int) -> None:
        self._port = port
        self._state = _State()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._server = ThreadingHTTPServer(("0.0.0.0", self._port), _make_handler(self._state))
        self._thread = threading.Thread(target=self._server.serve_forever, name="ops-http", daemon=True)
        self._thread.start()
        log.info("ops_server.started", port=self._port)

    def set_ready(self, ready: bool) -> None:
        self._state.ready = ready

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()
        if self._thread:
            self._thread.join(timeout=5.0)
        log.info("ops_server.stopped")
