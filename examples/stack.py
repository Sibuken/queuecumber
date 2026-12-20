"""Run a disposable example from the repository root."""

import argparse
import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg

from examples.settings import BusinessSettings


def port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def server(log: Path, url: str, *args: str) -> Generator[int]:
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
                    raise RuntimeError(f"Server unavailable. See {log}")
            yield process.pid
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(15)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()


def prefect(log: Path, dsn: str):
    for name in list(os.environ):
        if name.startswith("PREFECT_"):
            del os.environ[name]
    address = port()
    url = f"http://127.0.0.1:{address}/api"
    os.environ.update(
        PREFECT_HOME=str((log / "prefect").resolve()),
        PREFECT_API_URL=url,
        PREFECT_SERVER_DATABASE_CONNECTION_URL=dsn.replace(
            "postgresql:", "postgresql+asyncpg:"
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
    ):
        yield url


async def check_orders(url: str) -> None:
    from examples.application import client
    from examples.fastapi_sqlalchemy.workflows import fulfill

    order = {"order_id": "BOX-17", "units": 11}
    async with httpx.AsyncClient(base_url=url, trust_env=False) as http:
        with psycopg.connect(
            BusinessSettings().dsn.get_secret_value(), autocommit=True
        ) as db:
            # Refuse one outbox write. A partial commit would leave an orphan order.
            db.execute(
                "alter table qc_starts add constraint reject_test check (request_key <> 'pack-refused')"
            )
            refused = await http.post(
                "/orders",
                headers={"Connection": "close"},
                json={**order, "order_id": "refused"},
            )
            assert refused.status_code == 500
            assert (
                db.execute("select id from orders where id='refused'").fetchone()
                is None
            )
            db.execute("alter table qc_starts drop constraint reject_test")
        for _ in range(2):
            assert (await http.post("/orders", json=order)).status_code == 202
        assert (
            await http.post("/orders", json={**order, "units": 12})
        ).status_code == 409
        for _ in range(100):
            row = (await http.get("/orders/BOX-17")).raise_for_status().json()
            if row["delivery"] == "accepted":
                break
            await asyncio.sleep(0.2)
        else:
            raise TimeoutError(row)
    with psycopg.connect(BusinessSettings().dsn.get_secret_value()) as db:
        assert db.execute("select count(*) from qc_starts").fetchone() == (1,)
    async with client() as sdk:
        run = await sdk.get_run(row["run_id"])
        assert await run.result(timeout=15) == "BOX-17: 2 box(es)"
    async with httpx.AsyncClient(base_url=url, trust_env=False) as http:
        completed = (await http.get("/orders/BOX-17")).raise_for_status().json()
        assert completed["boxes"] == 2 and completed["run_id"] == row["run_id"]
    print(fulfill.name, completed)


def sample(module: str, expected: str) -> None:
    output = subprocess.check_output(
        [sys.executable, "-m", "examples." + module], text=True, timeout=90
    )
    print(output.strip())
    if expected not in output.splitlines():
        raise ValueError(f"{module} did not return {expected}")


def main() -> None:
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
            "migrate",
            "bench",
        ],
    )
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--delay-ms", type=int, default=10)
    args = parser.parse_args()
    if not 1 <= args.concurrency <= args.count or not 0 <= args.delay_ms <= 5000:
        parser.error("require 1 <= concurrency <= count and 0 <= delay-ms <= 5000")
    project = "qcex" + uuid4().hex[:12]
    log = Path("reports") / project
    log.mkdir(parents=True)
    print(log, flush=True)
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

    def dsn(service: str) -> str:
        host = subprocess.check_output(
            [*compose, "port", service, "5432"], text=True
        ).strip()
        return f"postgresql://qc:local-demo@{host}/qc"

    check = args.demo == "check"
    orders = check or args.demo == "orders"
    compare = args.demo in ("check", "bench", "migrate")
    services = ["worker"]
    if orders:
        services.append("relay")
    elif args.demo in ("io", "mixed"):
        services.append("orders")
    if compare:
        services.append("prefect-db")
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
        docker("up", "-d", "--wait", "--wait-timeout", "120", *services)
        os.environ["QUEUECUMBER_DSN"] = dsn("journal")
        if check:
            sample("hello.basic", "READY / BOX-17")
        for name, result in [
            ("retry", "BOX-17 found on attempt 2"),
            ("approval", "BOX-17 approved"),
        ]:
            if check or args.demo == name:
                sample("hello." + name, result)
        if orders or args.demo in ("io", "mixed"):
            os.environ["QUEUECUMBER_OUTBOX_DSN"] = dsn("orders")
        if check or args.demo in ("io", "cpu", "mixed"):
            from examples.workloads.demo import run

            asyncio.run(run(args.demo))
        if orders:
            with api(log, "fastapi_sqlalchemy") as url:
                if check:
                    asyncio.run(check_orders(url))
                else:
                    print(f"Open {url}/docs  (Ctrl+C to stop)", flush=True)
                    signal.pause()
        if compare:
            db = dsn("prefect-db")
            stack.enter_context(prefect(log, db))
            if check or args.demo == "migrate":
                for module in ("before", "after"):
                    sample("from_prefect." + module, "GROUND / BOX-17")
            if check or args.demo == "bench":
                from examples.benchmark.run import measure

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
                        "2",
                        "--with-healthcheck",
                    )
                )
                os.environ["DEMO_WORKER_PID"] = str(worker)
                with api(log, "benchmark") as url:
                    asyncio.run(
                        measure(
                            url,
                            log,
                            2 if check else args.count,
                            args.concurrency,
                            args.delay_ms,
                        )
                    )
            with psycopg.connect(db) as conn:
                if not conn.execute("select 1 from flow_run limit 1").fetchone():
                    raise RuntimeError("No Prefect flows recorded in PostgreSQL")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
