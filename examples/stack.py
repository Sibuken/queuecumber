# SPDX-FileCopyrightText: Queuecumber contributors

"""Run a disposable example from the repository root."""

import argparse
import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import AbstractContextManager, ExitStack, contextmanager, suppress
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import httpx
import psycopg

from examples.application import client
from examples.benchmark.run import measure
from examples.fastapi_sqlalchemy.workflows import fulfill
from examples.settings import BusinessSettings
from examples.workloads.demo import run

if TYPE_CHECKING:
    from collections.abc import Callable, Generator


def port() -> int:
    """Find a free local TCP port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def server(log: Path, url: str, *args: str) -> Generator[int]:
    """Run a subprocess until its endpoint is ready."""
    with log.open("w") as stream:
        process = subprocess.Popen(
            [sys.executable, "-m", *args],
            stdout=stream,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            with httpx.Client(timeout=2, trust_env=False) as http:
                deadline = time.monotonic() + 90
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        if http.get(url).is_success:
                            break
                    except httpx.TransportError:
                        pass
                    time.sleep(0.25)
                else:
                    msg = f"Server unavailable. See {log}"
                    raise RuntimeError(msg)
            yield process.pid
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(15)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()


def prefect(log: Path, dsn: str) -> AbstractContextManager[int]:
    """Start a local Prefect server for the comparison."""
    for name in list(os.environ):
        if name.startswith("PREFECT_"):
            del os.environ[name]
    address = port()
    url = f"http://127.0.0.1:{address}/api"
    os.environ.update(
        PREFECT_HOME=str((log / "prefect").resolve()),
        PREFECT_API_URL=url,
        PREFECT_SERVER_DATABASE_CONNECTION_URL=dsn.replace(
            "postgresql:",
            "postgresql+asyncpg:",
        ),
        PREFECT_SERVER_ANALYTICS_ENABLED="false",
        PREFECT_SERVER_EPHEMERAL_ENABLED="false",
        PREFECT_LOGGING_LEVEL="WARNING",
    )
    return server(
        log / "prefect.log",
        url + "/health",
        "prefect",
        "server",
        "start",
        "--host",
        "127.0.0.1",
        "--port",
        str(address),
        "--no-ui",
    )


@contextmanager
def api(log: Path, module: str) -> Generator[str]:
    """Serve an example API until the context closes."""
    address = port()
    url = f"http://127.0.0.1:{address}"
    with server(
        log / f"{module}.log",
        url + "/openapi.json",
        "uvicorn",
        f"examples.{module}.api:api",
        "--port",
        str(address),
        "--no-access-log",
    ) as pid:
        os.environ["BENCH_API_PID"] = str(pid)
        yield url


async def _check_rollback(http: httpx.AsyncClient, order: dict) -> None:
    with psycopg.connect(
        BusinessSettings().dsn.get_secret_value(),
        autocommit=True,
    ) as db:
        # Refuse one outbox write. A partial commit would leave an orphan order.
        db.execute(
            "alter table qc_starts add constraint reject_test check "
            "(request_key <> 'pack-refused')",
        )
        refused = await http.post(
            "/orders",
            headers={"Connection": "close"},
            json={**order, "order_id": "refused"},
        )
        if refused.status_code != HTTPStatus.INTERNAL_SERVER_ERROR:
            msg = "Outbox rejection did not fail the request"
            raise RuntimeError(msg)
        if (
            db.execute("select id from orders where id='refused'").fetchone()
            is not None
        ):
            msg = "Rejected order was not rolled back"
            raise RuntimeError(msg)
        db.execute("alter table qc_starts drop constraint reject_test")


async def check_orders(url: str) -> None:
    """Exercise rollback, duplicates and delivery through the order API."""
    order = {"order_id": "BOX-17", "units": 11}
    async with httpx.AsyncClient(base_url=url, trust_env=False) as http:
        await _check_rollback(http, order)
        for _ in range(2):
            if (
                await http.post("/orders", json=order)
            ).status_code != HTTPStatus.ACCEPTED:
                msg = "Order submission failed"
                raise RuntimeError(msg)
        if (
            await http.post("/orders", json={**order, "units": 12})
        ).status_code != HTTPStatus.CONFLICT:
            msg = "Expected a conflict for a changed order"
            raise RuntimeError(msg)
        for _ in range(100):
            row = (await http.get("/orders/BOX-17")).raise_for_status().json()
            if row["delivery"] == "accepted":
                break
            await asyncio.sleep(0.2)
        else:
            raise TimeoutError(row)
    with psycopg.connect(BusinessSettings().dsn.get_secret_value()) as db:
        if db.execute("select count(*) from qc_starts").fetchone() != (1,):
            msg = "Expected one outbox row after duplicate delivery"
            raise RuntimeError(msg)
    async with client() as sdk:
        run = await sdk.get_run(row["run_id"])
        if await run.result(timeout=15) != "BOX-17: 2 box(es)":
            msg = "Unexpected packing result"
            raise RuntimeError(msg)
    async with httpx.AsyncClient(base_url=url, trust_env=False) as http:
        completed = (await http.get("/orders/BOX-17")).raise_for_status().json()
        expected_boxes = 2
        if completed["boxes"] != expected_boxes:
            msg = "Unexpected number of boxes"
            raise RuntimeError(msg)
        if completed["run_id"] != row["run_id"]:
            msg = "Order returned a different run ID"
            raise RuntimeError(msg)
    print(fulfill.name, completed)


def sample(module: str, expected: str) -> None:
    """Execute an example and check its output."""
    output = subprocess.check_output(
        [sys.executable, "-m", "examples." + module],
        text=True,
        timeout=90,
    )
    print(output.strip())
    if expected not in output.splitlines():
        msg = f"{module} did not return {expected}"
        raise ValueError(msg)


async def _probe_temporal() -> None:
    from temporalio.client import Client  # noqa: PLC0415

    from examples.benchmark.temporal_ship import (  # noqa: PLC0415
        TASK_QUEUE,
        ShipmentWorkflow,
    )
    from examples.benchmark.temporal_ship import (  # noqa: PLC0415
        Shipment as TemporalShipment,
    )

    deadline = time.monotonic() + 90
    while True:
        try:
            client_t = await Client.connect(
                os.environ["TEMPORAL_ADDRESS"],
                namespace="default",
            )
            handle = await client_t.start_workflow(
                ShipmentWorkflow.run,
                TemporalShipment("probe", 0),
                id="bench-probe-" + uuid4().hex,
                task_queue=TASK_QUEUE,
            )
            receipt = await asyncio.wait_for(handle.result(), timeout=30)
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(1)
        else:
            if receipt.label != "GROUND / PROBE":
                msg = f"Unexpected Temporal probe receipt: {receipt!r}"
                raise RuntimeError(msg)
            return


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "demo",
        choices=[
            "io",
            "cpu",
            "mixed",
            "check",
            "orders",
            "retry",
            "approval",
            "webhook",
            "volume-events",
            "oslo",
            "migrate",
            "bench",
        ],
    )
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--delay-ms", type=int, default=10)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--sustained-seconds", type=float, default=0.0)
    parser.add_argument("--out", type=str, default=None)
    parser.add_argument("--allow-loaded", action="store_true")
    args = parser.parse_args()
    max_delay_ms = 5000
    if (
        not 1 <= args.concurrency <= args.count
        or not 0 <= args.delay_ms <= max_delay_ms
    ):
        parser.error("require 1 <= concurrency <= count and 0 <= delay-ms <= 5000")
    return args


def _journal_canary_dir(compose: list[str]) -> str:
    docker_bin = shutil.which("docker") or "docker"
    container = (
        subprocess.check_output([*compose, "ps", "-q", "journal"], text=True)
        .strip()
        .splitlines()[0]
    )
    mounts = subprocess.check_output(
        [
            docker_bin,
            "inspect",
            "--format",
            "{{range .Mounts}}{{.Destination}}={{.Source}}\n{{end}}",
            container,
        ],
        text=True,
    )
    for line in mounts.splitlines():
        dest, _, src = line.partition("=")
        if dest in ("/var/lib/postgresql/data", "/var/lib/postgresql"):
            return src
    msg = f"journal data mount not found in {mounts!r}"
    raise RuntimeError(msg)


def _collect_containers(compose: list[str]) -> dict[str, str]:
    mapping = {
        "worker": "worker",
        "journal": "journal",
        "prefect_db": "prefect-db",
        "temporal": "temporal",
        "temporal_db": "temporal-db",
    }
    found: dict[str, str] = {}
    for key, service in mapping.items():
        proc = subprocess.run(
            [*compose, "ps", "-q", service],
            capture_output=True,
            text=True,
            check=False,
        )
        cid = proc.stdout.strip().splitlines()
        if proc.returncode == 0 and cid:
            found[key] = cid[0]
    return found


def _compare(
    stack: ExitStack,
    db: str,
    log: Path,
    args: argparse.Namespace,
    compose: list[str],
) -> None:
    check = args.demo == "check"
    prefect_pid = stack.enter_context(prefect(log, db))
    os.environ["BENCH_PREFECT_SERVER_PID"] = str(prefect_pid)
    if check or args.demo == "migrate":
        for module in ("before", "after"):
            sample("from_prefect." + module, "GROUND / BOX-17")
    if check or args.demo == "bench":
        subprocess.run(
            [
                sys.executable,
                "-m",
                "prefect",
                "work-pool",
                "create",
                "quotes",
                "--type",
                "process",
            ],
            check=True,
            timeout=60,
        )
        health = port()
        os.environ.update(
            PREFECT_WORKER_QUERY_SECONDS="0.1",
            PREFECT_WORKER_WEBSERVER_HOST="127.0.0.1",
            PREFECT_WORKER_WEBSERVER_PORT=str(health),
        )
        worker = stack.enter_context(
            server(
                log / "worker.log",
                f"http://127.0.0.1:{health}/health",
                "prefect",
                "worker",
                "start",
                "--pool",
                "quotes",
                "--type",
                "process",
                "--limit",
                str(args.concurrency),
                "--with-healthcheck",
            ),
        )
        os.environ["DEMO_WORKER_PID"] = str(worker)
        temporal_host = subprocess.check_output(
            [*compose, "port", "temporal", "7233"],
            text=True,
        ).strip()
        os.environ["TEMPORAL_ADDRESS"] = temporal_host
        temporal_health = port()
        os.environ["TEMPORAL_HEALTH_PORT"] = str(temporal_health)
        temporal_worker = stack.enter_context(
            server(
                log / "temporal-worker.log",
                f"http://127.0.0.1:{temporal_health}/health",
                "examples.benchmark.temporal_worker",
            ),
        )
        os.environ["TEMPORAL_WORKER_PID"] = str(temporal_worker)
        asyncio.run(_probe_temporal())
        if not check:
            os.environ["BENCH_CANARY_DIR"] = _journal_canary_dir(compose)
        os.environ["BENCH_CONTAINERS"] = json.dumps(_collect_containers(compose))
        folder = Path(args.out) if args.out and not check else log
        folder.mkdir(parents=True, exist_ok=True)
        with api(log, "benchmark") as url:
            asyncio.run(
                measure(
                    url,
                    folder,
                    2 if check else args.count,
                    args.concurrency,
                    args.delay_ms,
                    repeats=1 if check else args.repeats,
                    sustained_seconds=0 if check else args.sustained_seconds,
                ),
            )
    with psycopg.connect(db) as conn:
        if not conn.execute("select 1 from flow_run limit 1").fetchone():
            msg = "No Prefect flows recorded in PostgreSQL"
            raise RuntimeError(msg)


def _examples(
    args: argparse.Namespace,
    log: Path,
    dsn: Callable[[str], str],
    *,
    orders: bool,
) -> None:
    check = args.demo == "check"
    if check:
        sample("hello.basic", "READY / BOX-17")
    for name, result in [
        ("retry", "BOX-17 found on attempt 2"),
        ("approval", "BOX-17 approved"),
        ("webhook", "PKG-17 signed by Sam"),
    ]:
        if check or args.demo == name:
            sample("hello." + name, result)
    if check or args.demo == "volume-events":
        sample("volume_events", "Second resize: 200 GiB")
    if orders or args.demo in ("io", "mixed"):
        os.environ["QUEUECUMBER_OUTBOX_DSN"] = dsn("orders")
    if check or args.demo in ("io", "cpu", "mixed"):
        asyncio.run(run(args.demo))
    if orders:
        with api(log, "fastapi_sqlalchemy") as url:
            if check:
                asyncio.run(check_orders(url))
            else:
                print(f"Open {url}/docs  (Ctrl+C to stop)", flush=True)
                signal.pause()


def _compose_cmd(project: str) -> list[str]:
    compose = [
        "docker",
        "compose",
        "-p",
        project,
        "-f",
        "examples/compose.yaml",
        "--profile",
        "benchmark",
    ]
    if override := os.environ.get("BENCH_COMPOSE_OVERRIDE"):
        compose.extend(
            arg
            for item in override.split(os.pathsep)
            if item.strip()
            for arg in ("-f", item.strip())
        )
    return compose


def main() -> None:
    """Run the example with its configured dependencies."""
    args = _arguments()
    if args.demo == "oslo":
        from examples.oslo.demo import main as oslo_demo  # noqa: PLC0415

        oslo_demo()
    else:
        _shared_stack(args)


def _shared_stack(args: argparse.Namespace) -> None:
    project = "qcex" + uuid4().hex[:12]
    log = Path("reports") / project
    log.mkdir(parents=True)
    print(log, flush=True)
    compose = _compose_cmd(project)

    def dsn(service: str) -> str:
        host = subprocess.check_output(
            [*compose, "port", service, "5432"],
            text=True,
        ).strip()
        return f"postgresql://qc:local-demo@{host}/qc"

    check = args.demo == "check"
    orders = check or args.demo == "orders"
    compare = args.demo in ("check", "bench", "migrate")
    if check or args.demo == "bench":
        os.environ["QUEUECUMBER_POOLS"] = json.dumps(
            {
                "workflow": args.concurrency,
                "async_io": args.concurrency,
                "isolated": 1,
            },
        )
        os.environ["BENCH_PREFECT_LIMIT"] = str(args.concurrency)
        os.environ["TEMPORAL_MAX_ACTIVITIES"] = str(args.concurrency)
        if args.allow_loaded or check:
            os.environ["BENCH_ALLOW_LOADED"] = "1"
    services = ["worker"]
    if orders:
        services.append("relay")
    elif args.demo in ("io", "mixed"):
        services.append("orders")
    if compare:
        services.append("prefect-db")
    if check or args.demo == "bench":
        services.append("temporal")
    with (log / "compose.log").open("w") as output, ExitStack() as stack:

        def docker(*args: str, required: bool = True) -> None:
            subprocess.run(
                [*compose, *args],
                stdout=output,
                stderr=subprocess.STDOUT,
                check=required,
                timeout=1200,
            )

        docker("build", "worker")
        stack.callback(
            subprocess.run,
            ["docker", "image", "rm", project + "-worker"],
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        stack.callback(docker, "down", "-v", "--remove-orphans")
        stack.callback(docker, "logs", required=False)
        docker("up", "-d", "--wait", "--wait-timeout", "240", *services)
        os.environ["QUEUECUMBER_DSN"] = dsn("journal")
        _examples(args, log, dsn, orders=orders)
        if compare:
            _compare(stack, dsn("prefect-db"), log, args, compose)


if __name__ == "__main__":
    with suppress(KeyboardInterrupt):
        main()
