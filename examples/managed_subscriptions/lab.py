# SPDX-FileCopyrightText: Queuecumber contributors

"""Local-only provider simulator, queue provisioning and disposable infrastructure."""

import json
import os
import secrets
import subprocess
import time
from base64 import b64encode
from contextlib import contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from uuid import uuid4

from queuecumber.subscriptions import RabbitMQ, SecretRef

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

LOOPBACK = "127.0.0.1"
_SUCCESS_CLASS = 2
REGIONS = ("east", "west")


@dataclass(repr=False)
class Lab:
    """All destinations belong to this temporary Compose project."""

    dsn: str
    password: str
    ports: dict[str, int]
    management: dict[str, int]
    compose: Callable[..., str]

    def endpoint(self, region: str) -> dict:
        """Pin the endpoint including the virtual host and local TLS exception."""
        return {
            "host": LOOPBACK,
            "port": self.ports[region],
            "virtual_host": "/",
            "tls_profile": "local",
        }

    def connection(self, region: str) -> RabbitMQ.Connection:
        """Pair a trusted local endpoint with its versioned credential."""
        return RabbitMQ.Connection(
            **self.endpoint(region),
            credentials=SecretRef(region, version="one"),
        )

    def authorize(self, namespace: str, tenant: str, action: str, target: str) -> bool:
        """Allow only the lab's own workflow, bindings and credential pairs."""
        if (namespace, tenant) != ("cloud", "storage"):
            return False
        grants = {
            "start": "disks.attach",
            "subscriptions.signal": "disks.attach",
            "subscriptions.start": "disks.import",
            "subscriptions.definition": "disks@2",
        }
        if action in grants:
            return target == grants[action]
        if action == "subscriptions.connection":
            return any(
                target == self.connection(region).authorization_target(region)
                for region in self.ports
            )
        if action in (
            "subscriptions.validate",
            "subscriptions.upsert",
            "subscriptions.get",
            "subscriptions.remove",
        ):
            return target in self.ports
        return action == "read"

    def request(
        self,
        region: str,
        method: str,
        path: str,
        data: dict | None = None,
    ) -> dict:
        """Use RabbitMQ's management API as an independent provider."""
        conn = HTTPConnection(LOOPBACK, self.management[region], timeout=5)
        token = b64encode(f"sample:{self.password}".encode()).decode()
        try:
            conn.request(
                method,
                "/api/" + path,
                None if data is None else json.dumps(data),
                {"Content-Type": "application/json", "Authorization": "Basic " + token},
            )
            result = conn.getresponse()
            if result.status // 100 != _SUCCESS_CLASS:
                raise RuntimeError(result.status)
            return json.loads(result.read() or b"{}")
        finally:
            conn.close()

    def provision(self) -> None:
        """Provision durable queues and a dead-letter route before starting readers."""
        for region in REGIONS:
            until = time.monotonic() + 30
            while True:
                try:
                    self.request(
                        region,
                        "PUT",
                        "queues/%2F/disk.dead",
                        {"durable": True, "arguments": {}},
                    )
                    break
                except OSError, RuntimeError:
                    if time.monotonic() >= until:
                        raise
                    time.sleep(0.5)
            self.request(
                region,
                "PUT",
                "queues/%2F/disk.events",
                {
                    "durable": True,
                    "arguments": {
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": "disk.dead",
                    },
                },
            )

    def publish(self, region: str, body: dict) -> None:
        """Simulate a persistent provider message and require a matching queue."""
        self.publish_bytes(
            region,
            "%2F/amq.default",
            "disk.events",
            json.dumps(body).encode(),
        )

    def publish_bytes(
        self,
        region: str,
        exchange: str,
        routing_key: str,
        body: bytes,
    ) -> None:
        """Publish exact bytes via the local management API and check routing."""
        result = self.request(
            region,
            "POST",
            f"exchanges/{exchange}/publish",
            {
                "routing_key": routing_key,
                "properties": {"delivery_mode": 2, "content_type": "application/json"},
                "payload": b64encode(body).decode(),
                "payload_encoding": "base64",
            },
        )
        if result.get("routed") is not True:
            message = "broker could not route provider event"
            raise RuntimeError(message)

    def policy(self, path: Path) -> dict:
        """Keep credentials outside the journal. Grant each region its own file."""
        rules = []
        for region in REGIONS:
            secret = path / region
            secret.write_text(
                json.dumps({"username": "sample", "password": self.password}),
            )
            secret.chmod(0o600)
            rules.append(
                {
                    "namespace": "cloud",
                    "tenant": "storage",
                    "name": "disks",
                    "id": region,
                    "targets": ["disks.attach"],
                    "start_targets": ["disks.import"],
                    "endpoint": self.endpoint(region),
                    "allow_plain": True,
                    "secret_id": region,
                    "versions": {"one": str(secret)},
                },
            )
        return {"bindings": rules}


def worker_environment() -> dict[str, str]:
    """Keep local demos independent from configured applications and journals."""
    return {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("QUEUECUMBER_", "QC_", "COMPOSE_"))
        and key not in {"STANDBY", "LAB_PASSWORD"}
    }


@contextmanager
def local_services(compose_file: Path, *, profile: str | None = None) -> Generator[Lab]:
    """Create two isolated brokers and a journal with random loopback ports."""
    env = worker_environment()
    env["LAB_PASSWORD"] = secrets.token_hex(24)
    project = (profile or "disklab") + uuid4().hex[:12]
    base = ["docker", "compose", "-p", project, "-f", str(compose_file)]
    if profile:
        base.extend(["--profile", profile])

    def compose(*args: str) -> str:
        return subprocess.check_output(
            [*base, *args],
            env=env,
            text=True,
            timeout=120,
        ).strip()

    def port(node: str, number: int) -> int:
        return int(compose("port", node, str(number)).split(":")[-1])

    try:
        compose("up", "--wait", "--wait-timeout", "90", "-d")
        password = env["LAB_PASSWORD"]
        db_port = port("journal", 5432)
        lab = Lab(
            f"postgresql://postgres:{password}@{LOOPBACK}:{db_port}/postgres",
            password,
            {k: port(k, 5672) for k in REGIONS},
            {k: port(k, 15672) for k in REGIONS},
            compose,
        )
        yield lab
    finally:
        compose("down", "-v", "-t", "2")


@contextmanager
def local_lab() -> Generator[Lab]:
    """Start and tear down only this example's containers and worker."""
    with local_services(Path(__file__).with_name("compose.yaml")) as lab:
        lab.provision()
        with TemporaryDirectory() as work:
            folder = Path(work)
            policy = folder / "policy.json"
            policy.write_text(json.dumps(lab.policy(folder)))
            runtime = {
                **worker_environment(),
                "QUEUECUMBER_APP": "examples.managed_subscriptions:app",
                "QUEUECUMBER_DSN": lab.dsn,
                "DEMO_INVENTORY_DSN": lab.dsn,
                "QUEUECUMBER_LISTEN_DSN": lab.dsn,
                "QUEUECUMBER_SUBSCRIPTION_POLICY": str(policy),
                "QUEUECUMBER_HTTP": "127.0.0.1:0",
                "QUEUECUMBER_POOLS": '{"workflow":2,"async_io":2}',
            }
            subprocess.run(["queuecumber", "db", "migrate"], env=runtime, check=True)
            with subprocess.Popen(
                ["queuecumber", "worker", "start"],
                env=runtime,
                stdout=subprocess.DEVNULL,
            ) as worker:
                try:
                    yield lab
                finally:
                    worker.terminate()
                    try:
                        worker.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        worker.kill()
