# SPDX-FileCopyrightText: Queuecumber contributors

"""Disposable subscription acceptance lab. No production DSNs or credentials."""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from tests.release.lab import POSTGRES_IMAGE

if TYPE_CHECKING:
    from collections.abc import Iterator

    import pika

ROOT = Path(__file__).resolve().parents[2]
BIN = ROOT / "target/debug/queuecumber"
APP = ROOT / "tests/subscriptions/fixtures"
LAB = "qcsub" + uuid4().hex[:12]


def command(*args: str | Path, env: dict | None = None, check: bool = True) -> str:
    """Capture output without exposing process environments."""
    return subprocess.run(
        args,
        capture_output=True,
        env=env,
        check=check,
        timeout=90,
        text=True,
    ).stdout.strip()


def docker(*args: str, env: dict | None = None, check: bool = True) -> str:
    """Use only the disposable containers created by this lab."""
    return command("docker", *args, env=env, check=check)


def environment() -> dict:
    """Avoid inheriting an operator's Queuecumber settings."""
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("QUEUECUMBER_") and k != "STANDBY"
    }
    env.update(
        PYTHONPATH=f"{ROOT}/python:{APP}:{ROOT}",
        QUEUECUMBER_APP="resources:app",
        PATH=f"{BIN.parent}:{ROOT}/.venv/bin:" + env["PATH"],
    )
    return env


@contextmanager
def database(*, migrate: bool = True, limited: bool = False) -> Iterator[dict]:
    """Create a unique PostgreSQL 15 journal on a random loopback port."""
    env = environment()
    name = LAB + uuid4().hex[:5]
    env["POSTGRES_PASSWORD"] = secrets.token_hex(16)
    docker(
        "run",
        "--rm",
        "-d",
        "--name",
        name,
        "-e",
        "POSTGRES_PASSWORD",
        "-p",
        "127.0.0.1::5432",
        *(["--cpus", "3", "--memory", "2g"] if limited else []),
        POSTGRES_IMAGE,
        "-c",
        "shared_preload_libraries=pg_stat_statements",
        "-c",
        "pg_stat_statements.track=all",
        "-c",
        "max_connections=250",
        env=env,
    )
    try:
        port = docker("port", name, "5432").split(":")[-1]
        dsn = f"postgresql://postgres:{env['POSTGRES_PASSWORD']}@127.0.0.1:{port}/postgres"
        env.update(QUEUECUMBER_DSN=dsn, QUEUECUMBER_LISTEN_DSN=dsn, QC_DB_NAME=name)
        for _ in range(90):
            try:
                with psycopg.connect(dsn, connect_timeout=2) as c:
                    c.execute("create extension pg_stat_statements")
                break
            except psycopg.OperationalError:
                time.sleep(0.2)
        else:
            raise TimeoutError
        if migrate:
            command(BIN, "db", "migrate", env=env)
        yield env
    finally:
        docker("stop", "-t", "2", name, check=False)


def connect(env: dict) -> psycopg.Connection:
    """Open an independent transaction stream."""
    return psycopg.connect(
        env["QUEUECUMBER_DSN"],
        autocommit=True,
        options="-c search_path=queuecumber,pg_catalog -c statement_timeout=5000",
    )


def op(db: psycopg.Connection, action: str, **request: object) -> object:
    """Apply one management operation."""
    return db.execute(
        "select subscription_control(%s,%s)",
        (action, Jsonb(request)),
    ).fetchone()[0]


def manifest(env: dict) -> dict:
    """Export the trusted resource app."""
    return json.loads(command(BIN, "catalog", "export", env=env))


@contextmanager
def brokers(env: dict, path: Path) -> Iterator[dict]:
    """Two independent RabbitMQ nodes with real TLS listeners."""
    tls = path / "tls"
    tls.mkdir(mode=0o755)
    command(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        tls / "key.pem",
        "-out",
        tls / "ca.pem",
        "-days",
        "2",
        "-subj",
        "/CN=QC test CA",
    )
    command(
        "openssl",
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        tls / "host.pem",
        "-out",
        tls / "host.csr",
        "-subj",
        "/CN=localhost",
    )
    (tls / "ext").write_text(
        "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n",
    )
    command(
        "openssl",
        "x509",
        "-req",
        "-in",
        tls / "host.csr",
        "-CA",
        tls / "ca.pem",
        "-CAkey",
        tls / "key.pem",
        "-CAcreateserial",
        "-out",
        tls / "cert.pem",
        "-days",
        "2",
        "-extfile",
        tls / "ext",
    )
    (tls / "key.pem").unlink()
    (tls / "host.pem").chmod(0o644)
    (tls / "rabbitmq.conf").write_text(
        "listeners.tcp.default=5672\nlisteners.ssl.default=5671\nssl_options.cacertfile=/lab/ca.pem\nssl_options.certfile=/lab/cert.pem\nssl_options.keyfile=/lab/host.pem\nssl_options.verify=verify_none\nssl_options.fail_if_no_peer_cert=false\n",
    )
    env.update(
        QC_LAB_PASSWORD=secrets.token_urlsafe(24),
        QC_LAB_TLS=str(tls),
        QC_LAB_PROJECT=LAB + uuid4().hex[:6],
    )
    try:
        compose(env, "up", "-d", "--wait", "--wait-timeout", "75")
        result = {}
        for node in ("east", "west"):
            result[node] = [
                int(compose(env, "port", node, p).split(":")[-1])
                for p in ("5672", "5671")
            ]
        yield result
    finally:
        compose(env, "down", "-v", "-t", "2", check=False)


def compose(env: dict, *args: str, check: bool = True) -> str:
    """Use a unique Compose project and remove only that project's volumes."""
    return docker(
        "compose",
        "-p",
        env["QC_LAB_PROJECT"],
        "-f",
        str(APP.parent / "compose.yaml"),
        *args,
        env=env,
        check=check,
    )


def producer(env: dict, port: int) -> pika.BlockingConnection:
    """Create an independent confirming publisher for one broker."""
    import pika

    return pika.BlockingConnection(
        pika.ConnectionParameters(
            "127.0.0.1",
            port,
            credentials=pika.PlainCredentials("lab", env["QC_LAB_PASSWORD"]),
            heartbeat=0,
        ),
    )


def channel(env: dict, port: int, queue: str = "resource.events"):
    """Provision topology separately from the reader and publish independently."""
    channel = producer(env, port).channel()
    channel.queue_declare(queue + ".dead", durable=True)
    channel.queue_declare(
        queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": queue + ".dead",
        },
    )
    channel.confirm_delivery()
    return channel


def wait_for(predicate, seconds=25):
    """Bound each observation and fail on timeout."""
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if result := predicate():
            return result
        time.sleep(0.1)
    message = "observation timed out"
    raise AssertionError(message)


def worker_env(env: dict, path: Path, entries: list[dict], **settings) -> dict:
    """Write a trusted manifest and an exact binding policy."""
    env = env.copy()
    env.pop("QC_LAB_PASSWORD", None)
    catalog = path / "manifest.json"
    catalog.write_text(json.dumps(manifest(env)))
    policy = path / "bindings.json"
    policy.write_text(json.dumps({"bindings": entries, **settings}))
    env.update(
        QUEUECUMBER_CATALOG_FILE=str(catalog),
        QUEUECUMBER_SUBSCRIPTION_POLICY=str(policy),
        QUEUECUMBER_HTTP="127.0.0.1:0",
    )
    return env


@contextmanager
def process(env: dict, path: Path, *, only: bool = True) -> Iterator[subprocess.Popen]:
    """Capture only the worker's own diagnostic streams."""
    with path.open("wb") as stream:
        task = subprocess.Popen(
            [BIN, "worker", "start", *(["--subscriptions-only"] if only else [])],
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
        )
        try:
            yield task
        finally:
            if task.poll() is None:
                task.terminate()
                try:
                    task.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    task.kill()
                    task.wait()


def worker(db, action, session, **kw):
    """Execute an ownership operation."""
    return db.execute(
        "select subscription_worker(%s,%s)",
        (action, Jsonb({"session": session, **kw})),
    ).fetchone()[0]


ENDPOINT = {
    "host": "localhost",
    "port": 5671,
    "virtual_host": "/",
    "tls_profile": "default",
}
SCOPE = {
    "namespace": "cloud",
    "tenant": "test",
    "name": "resources",
    "id": "*",
    "endpoint": ENDPOINT,
    "secret_id": "test",
    "versions": ["one"],
    "targets": ["resources.wait.v1"],
}


def register(db, plan, **kw):
    """Advertise an isolated test session."""
    session = str(uuid4())
    db.execute(
        "insert into worker_sessions(id,build,active,ready,expires_at,manifest) "
        "select %s,%s,true,true,clock_timestamp()+interval '20s',"
        "jsonb_object_agg(name,registration_id) from catalog",
        (session, kw.get("build", "001")),
    )
    args = {
        "capacity": 10,
        "role": "combined",
        "queue": "default",
        "plans": [plan],
        "build": "001",
        "scopes": [SCOPE],
    } | kw
    args["scopes"] = [dict(scope, index=i) for i, scope in enumerate(args["scopes"])]
    if not worker(db, "register", session, **args)["ok"]:
        message = "Registration failed"
        raise AssertionError(message)
    return session


def add(db, plan, key, **kw):
    """Bind the published plan to a source."""
    cfg = {
        "endpoint": ENDPOINT,
        "credential": {"kind": "ref", "id": "test", "version": "one"},
        "metadata": {},
    }
    req = {
        "namespace": "cloud",
        "tenant": "test",
        "id": key,
        "name": "resources",
        "version": "1",
        "config": cfg,
        "plan": plan,
        "request_id": str(uuid4()),
    }
    return op(db, "upsert", **(req | kw))


def start(db, address):
    """Create a recipient for the resource signal fixture."""
    run = str(uuid4())
    registration = db.execute(
        "select registration_id from catalog where name='resources.wait.v1'",
    ).fetchone()[0]
    db.execute(
        "select apply('start',%s)",
        (
            Jsonb(
                {
                    "namespace": "cloud",
                    "tenant": "test",
                    "workflow": "resources.wait.v1",
                    "workflow_id": address,
                    "input": "r-7",
                    "run": run,
                    "key": run,
                    "registration": registration,
                },
            ),
        ),
    )
    return run


def send(db, token, msg):
    """Deliver a projection with its independently issued lease."""
    return db.execute(
        "select subscription_dispatch(%s,%s)",
        (Jsonb(token), Jsonb(msg)),
    ).fetchone()[0]


def binding(key, port, path, *, tls=False):
    """Build a worker binding for one disposable endpoint."""
    endpoint = {
        "host": "localhost" if tls else "127.0.0.1",
        "port": port,
        "virtual_host": "/",
        "tls_profile": "lab" if tls else "local",
    }
    return {
        "namespace": "cloud",
        "tenant": "test",
        "name": "resources",
        "id": key,
        "targets": ["resources.wait.v1"],
        "endpoint": endpoint,
        "secret_id": "lab",
        "versions": {
            "one": str(path / "secret.json"),
            "two": str(path / "second.json"),
        },
        "allow_plain": not tls,
        "tls_roots": str(path / "tls/ca.pem"),
    }


def config(entry, version="one"):
    """Match the requested credential version to the public endpoint."""
    return {
        "endpoint": entry["endpoint"],
        "credential": {"kind": "ref", "id": "lab", "version": version},
        "metadata": {},
    }


def status(db, key):
    """Read the source status in the lab tenant."""
    return op(db, "get", namespace="cloud", tenant="test", id=key)


def change(db, key, action, **kw):
    """Submit an independent mutation with a new command ID."""
    return op(
        db,
        action,
        **(
            {
                "namespace": "cloud",
                "tenant": "test",
                "id": key,
                "request_id": str(uuid4()),
            }
            | kw
        ),
    )


def event(key, **values):
    """Create a resource notification with optional overrides."""
    return {
        "id": key,
        "kind": "resource.ready",
        "data": {"key": "r-7", "state": "READY"},
        **values,
    }


def publish(ch, item):
    """Send one message through the independent publisher."""
    ch.basic_publish(
        "",
        "resource.events",
        json.dumps(item).encode() if not isinstance(item, bytes) else item,
    )


def count(db, table="signals"):
    """Count journal records using a quoted table identifier."""
    from psycopg import sql

    return db.execute(
        sql.SQL("select count(*) from {}").format(sql.Identifier(table)),
    ).fetchone()[0]


def queue_count(ch, queue="resource.events"):
    """Observe ready messages without consuming them."""
    return ch.queue_declare(queue, passive=True).method.message_count


def prepare(env, nodes, path):
    """Provision matching secrets and application bindings."""
    entries = [binding(node, ports[0], path) for node, ports in nodes.items()]
    auth = json.dumps({"username": "lab", "password": env["QC_LAB_PASSWORD"]})
    (path / "secret.json").write_text(auth)
    (path / "second.json").write_text(auth)
    return entries


def http_get(port, path):
    """Read a diagnostic endpoint on the local worker."""
    from http.client import HTTPConnection

    conn = HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.read().decode()
    finally:
        conn.close()
