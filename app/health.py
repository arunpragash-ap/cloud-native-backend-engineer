import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest


class ProcessHealth:
    def __init__(self, role):
        self.role = role
        self.inflight = {}
        self.sample = (0, False, None if role == "scheduler" else False)

    def update(self, database, broker):
        self.sample = (time.monotonic(), database, broker)

    def report(self):
        updated, database, broker = self.sample
        responsive = time.monotonic() - updated < 10
        started = min(tuple(self.inflight.values()), default=None)
        age = 0 if started is None else time.monotonic() - started
        ok = age < 30 and responsive and database and broker is not False
        return (200 if ok else 503), {
            "process": self.role, "database_pool": database,
            "broker": "unused" if broker is None else broker, "heartbeat": responsive,
            "inflight_seconds": age,
        }

    def serve(self):
        health = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/metrics":
                    self.send_response(200)
                    self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                    self.end_headers()
                    self.wfile.write(generate_latest())
                    return
                if self.path != "/healthz":
                    self.send_error(404)
                    return
                status, report = health.report()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(report).encode())

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("0.0.0.0", 9100), Handler)
        Thread(target=server.serve_forever, daemon=True).start()
        return server
