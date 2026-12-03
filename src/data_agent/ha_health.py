"""Internal liveness/readiness endpoints; no credentials or workspace data in responses."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from time import monotonic

from .common import DataAgentError
from .ha_admin import status


def make_server(settings, *, bind="127.0.0.1", port=8502, web_port=None):
    lock = Lock()
    cached = {"at": 0.0, "ready": False}

    def ready():
        with lock:
            if monotonic() - cached["at"] < 1:
                return cached["ready"]
            try:
                value = status(settings)["ready"]
                if web_port is not None:
                    import httpx

                    response = httpx.get(
                        f"http://127.0.0.1:{web_port}/_stcore/health", timeout=1, trust_env=False
                    )
                    value = value and response.status_code == 200
            except (DataAgentError, OSError):
                value = False
            except Exception:
                # Readiness is fail-closed, including protocol/driver errors. The endpoint
                # never returns exception details, DSNs or third-party response bodies.
                value = False
            cached.update(at=monotonic(), ready=value)
            return value

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/live", "/ready"):
                self.send_error(404)
                return
            value = True if self.path == "/live" else ready()
            payload = json.dumps({"live" if self.path == "/live" else "ready": value}).encode()
            self.send_response(200 if value else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_):
            pass

    return ThreadingHTTPServer((bind, port), Handler)
