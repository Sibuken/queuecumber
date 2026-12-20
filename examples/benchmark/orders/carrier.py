# SPDX-FileCopyrightText: Queuecumber contributors

"""A separate rate service with deterministic replies and auditable call counts."""

import json
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_REQUEST_BYTES = 1024
calls: Counter[str] = Counter()
lock = threading.Lock()


class Rates(BaseHTTPRequestHandler):
    """Serve reproducible carrier quotes and track calls by order."""

    def reply(self, body: object) -> None:
        """Send a JSON response with its content length."""
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        """Return the number of calls received for each order."""
        if self.path != "/calls":
            self.send_error(404)
            return
        with lock:
            self.reply(dict(calls))

    def do_POST(self) -> None:
        """Calculate a quote after the requested delay."""
        size = int(self.headers.get("Content-Length", "0"))
        if self.path != "/quote" or not 1 <= size <= MAX_REQUEST_BYTES:
            self.send_error(400)
            return
        payload = json.loads(self.rfile.read(size))
        key = payload["id"]
        with lock:
            calls[key] += 1
        time.sleep(min(5000, max(0, payload["delay_ms"])) / 1000)
        self.reply({"id": key, "cents": 400 + 25 * payload["units"]})


if __name__ == "__main__":
    ThreadingHTTPServer.request_queue_size = 128
    # Listen on the Compose network. Only localhost is published on the host.
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Rates)  # noqa: S104
    server.serve_forever()
