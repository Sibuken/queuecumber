# SPDX-FileCopyrightText: Queuecumber contributors

"""Local provider setup and observations. Only the native reader consumes AMQP."""

import asyncio
import json
import re
import secrets
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from examples.oslo import QUEUE, WORKFLOW, events
from queuecumber.subscriptions import RabbitMQ, SecretRef

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from examples.managed_subscriptions.lab import Lab

EXCHANGE = "nova"
DLQ = QUEUE + ".dead"
TENANT = "operations"


@dataclass(frozen=True)
class Installation:
    """One local Nova notification stream and its mounted secret versions."""

    lab: Lab
    folder: Path
    name: str
    vhost: str
    topic: str
    versions: tuple[int, ...] = (1,)
    wait_ms: int = 0

    @property
    def endpoint(self) -> dict:
        """Pin the allocated loopback port and the installation's vhost."""
        return {**self.lab.endpoint(self.name), "virtual_host": self.vhost}

    @property
    def secret_id(self) -> str:
        """Use a logical secret name in the journal."""
        return f"nova/{self.name}"

    def connection(self, version: int) -> RabbitMQ.Connection:
        """Select a secret version without passing a password to the SDK."""
        return RabbitMQ.Connection(
            **self.endpoint,
            credentials=SecretRef(self.secret_id, version=str(version)),
        )

    def secret_path(self, version: int) -> Path:
        """Locate one credential version in the private lab directory."""
        return self.folder / f"{self.name}-{version}.json"

    def issue_password(self, version: int) -> None:
        """Change the account on the broker and publish a new mounted secret."""
        user = f"reader-{self.name}"
        password = secrets.token_hex(24)
        self.lab.request(
            self.name,
            "PUT",
            f"users/{user}",
            {"password": password, "tags": ""},
        )
        self.lab.request(
            self.name,
            "PUT",
            f"permissions/{self.vhost}/{user}",
            {"configure": "^$", "read": f"^{re.escape(QUEUE)}$", "write": "^$"},
        )
        path = self.secret_path(version)
        path.touch(mode=0o600, exist_ok=False)
        path.write_text(json.dumps({"username": user, "password": password}))

    def binding(self) -> dict:
        """Authorize only the planned secret versions before startup."""
        return {
            "namespace": "cloud",
            "tenant": TENANT,
            "name": events.name,
            "id": self.name,
            "targets": [WORKFLOW],
            "endpoint": self.endpoint,
            "allow_plain": True,
            "secret_id": self.secret_id,
            "versions": {str(v): str(self.secret_path(v)) for v in self.versions},
            "wait_ms": self.wait_ms,
        }

    def provision(self) -> None:
        """Give Queuecumber a dedicated queue, DLQ and topic binding before startup."""
        until = time.monotonic() + 30
        while True:
            try:
                self.lab.request(self.name, "PUT", f"vhosts/{self.vhost}", {})
                break
            except OSError, RuntimeError:
                if time.monotonic() >= until:
                    raise
                time.sleep(0.5)
        self.lab.request(
            self.name,
            "PUT",
            f"permissions/{self.vhost}/sample",
            {"configure": ".*", "read": ".*", "write": ".*"},
        )
        self.lab.request(
            self.name,
            "PUT",
            f"exchanges/{self.vhost}/{EXCHANGE}",
            {"type": "topic", "durable": True, "arguments": {}},
        )
        self.lab.request(
            self.name,
            "PUT",
            f"queues/{self.vhost}/{DLQ}",
            {"durable": True, "arguments": {}},
        )
        self.lab.request(
            self.name,
            "PUT",
            f"queues/{self.vhost}/{QUEUE}",
            {
                "durable": True,
                "arguments": {
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": DLQ,
                },
            },
        )
        self.lab.request(
            self.name,
            "POST",
            f"bindings/{self.vhost}/e/{EXCHANGE}/q/{QUEUE}",
            {"routing_key": self.topic, "arguments": {}},
        )
        self.issue_password(1)

    def publish(self, body: bytes) -> None:
        """Act as Nova's publisher through a topic exchange, outside Queuecumber."""
        self.lab.publish_bytes(self.name, f"{self.vhost}/{EXCHANGE}", self.topic, body)

    def broker_app(self, command: str) -> None:
        """Make the reconnect window reproducible on this local broker only."""
        self.lab.compose("exec", "-T", self.name, "rabbitmqctl", command)

    async def wait_queue(self, queue: str, ready: Callable[[dict], bool]) -> dict:
        """Observe the queue without fetching a message or competing for delivery."""
        async with asyncio.timeout(35):
            while True:
                info = await asyncio.to_thread(
                    self.lab.request,
                    self.name,
                    "GET",
                    f"queues/{self.vhost}/{queue}",
                )
                if ready(info):
                    return info
                await asyncio.sleep(0.25)

    async def consumer(self, *, acknowledgements: int = 0) -> str:
        """Read the actual channel identity and the broker's ACK count."""
        info = await self.wait_queue(
            QUEUE,
            lambda q: (
                len(q.get("consumer_details", [])) == 1
                and q.get("message_stats", {}).get("ack", 0) >= acknowledgements
                and q.get("messages_unacknowledged") == 0
                and q.get("messages_ready") == 0
            ),
        )
        return info["consumer_details"][0]["channel_details"]["name"]
