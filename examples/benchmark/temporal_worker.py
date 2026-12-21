# SPDX-FileCopyrightText: Queuecumber contributors

"""Temporal worker process for the FastAPI benchmark comparison."""

import asyncio
import logging
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from temporalio.client import Client
from temporalio.worker import Worker

from examples.benchmark.temporal_ship import (
    TASK_QUEUE,
    ShipmentWorkflow,
    carrier_activity,
)


class Health(BaseHTTPRequestHandler):
    """Minimal loopback readiness endpoint for the launcher subprocess check."""

    def do_GET(self) -> None:
        """Respond 200 OK to health probes."""
        self.send_response(HTTPStatus.OK)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        """Silence default request logging during benchmark runs."""


async def main() -> None:
    """Connect to Temporal and serve benchmark workflows and activities."""
    logging.basicConfig(level=logging.WARNING)
    health_port = os.environ.get("TEMPORAL_HEALTH_PORT")
    if health_port:
        server = ThreadingHTTPServer(("127.0.0.1", int(health_port)), Health)
        threading.Thread(target=server.serve_forever, daemon=True).start()
    client = await Client.connect(os.environ["TEMPORAL_ADDRESS"], namespace="default")
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[ShipmentWorkflow],
        activities=[carrier_activity],
        max_concurrent_activities=int(os.environ.get("TEMPORAL_MAX_ACTIVITIES", "1")),
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
