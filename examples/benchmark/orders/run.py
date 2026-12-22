# SPDX-FileCopyrightText: Queuecumber contributors

"""Burst orders into FastAPI and reconcile every request with both databases."""

import argparse
import asyncio
import json
import logging
import shutil
import subprocess
import time
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from examples.benchmark.orders.resources import monitor, output
from examples.benchmark.orders.stats import summarize

logger = logging.getLogger(__name__)
MIN_BATCH = 2
MAX_ASYNC_SLOTS = 16
MAX_BATCH = 20
MAX_CONCURRENCY = 50
MAX_DELAY_MS = 5000
SCHEMA = """
    create table load_orders(
    id text primary key, units int not null,
        created timestamptz not null default clock_timestamp(),
    status text not null default 'pending', cents int, carrier_ms float8,
        worker_pid int
    )
    """


def endpoint(compose: list[str], name: str, port: int) -> str:
    """Resolve a published Compose port."""
    return output(*compose, "port", name, str(port))


def dsn(compose: list[str], name: str) -> str:
    """Build a PostgreSQL URL for a benchmark service."""
    return "postgresql://qc:local-demo@" + endpoint(compose, name, 5432) + "/qc"


async def wait_for_runs(db: psycopg.Connection, engine: str, ids: list[str]) -> None:
    """Poll until all submitted runs have completed."""
    if engine == "prefect":
        sql = (
            "select state_type::text, count(*) from flow_run where "
            "id=any(%s::uuid[]) group by 1"
        )
        success = "COMPLETED"
    else:
        sql = (
            "select status, count(*) from queuecumber.runs where "
            "run_id=any(%s::uuid[]) group by 1"
        )
        success = "SUCCEEDED"
    async with asyncio.timeout(90 + 5 * len(ids)):
        while True:
            states = dict(db.execute(sql, (ids,)).fetchall())
            if states == {success: len(ids)}:
                return
            if set(states) & {
                "CRASHED",
                "FAILED",
                "CANCELLED",
                "TIMED_OUT",
                "NON_DETERMINISTIC",
            }:
                raise RuntimeError(states)
            await asyncio.sleep(0.5)


@dataclass(frozen=True)
class Scenario:
    """One named submission burst for a single engine."""

    engine: str
    count: int
    batch: int
    name: str


async def burst(
    http: httpx.AsyncClient,
    compose: list[str],
    args: argparse.Namespace,
    folder: Path,
    scenario: Scenario,
) -> dict:
    """Measure concurrent submissions and completion latency."""
    engine, count, batch, name = (
        scenario.engine,
        scenario.count,
        scenario.batch,
        scenario.name,
    )
    groups = [
        [{"id": uuid4().hex, "units": 1 + (n + i) % 25} for i in range(batch)]
        for n in range(0, count, batch)
    ]
    semaphore = asyncio.Semaphore(args.concurrency)

    async def accept(orders: list[dict]) -> dict:
        async with semaphore:
            start = time.perf_counter()
            response = await http.post(
                f"/orders/{engine}",
                json={"orders": orders, "delay_ms": args.delay_ms},
            )
            elapsed = (time.perf_counter() - start) * 1000
            if response.status_code != HTTPStatus.ACCEPTED:
                raise RuntimeError((response.status_code, response.text[:300]))
            return dict(orders=orders, http_ms=elapsed, **response.json())

    logger.info("%s: %s orders, batch size %s", name, count, batch)
    business = dsn(compose, "orders")
    orchestrator = dsn(compose, "journal" if engine == "queuecumber" else "prefect-db")
    with (
        psycopg.connect(business, autocommit=True) as db,
        psycopg.connect(orchestrator, autocommit=True) as backend,
    ):
        async with monitor(compose, engine) as samples:
            clock = db.execute(
                "select extract(epoch from clock_timestamp())::float8 as t",
            ).fetchone()
            if clock is None:
                msg = "Missing database timestamp"
                raise RuntimeError(msg)
            start = clock[0]
            requests = await asyncio.gather(*(accept(g) for g in groups))
            await wait_for_runs(backend, engine, [r["run_id"] for r in requests])
            # Capture the end of the last Process worker child.
            await asyncio.sleep(1)
        keys = [item["id"] for group in groups for item in group]
        orders = (
            db.cursor(row_factory=dict_row)
            .execute(
                """select id, units, cents, status, worker_pid, carrier_ms,
            extract(epoch from created)::float8 as created,
            extract(epoch from pg_xact_commit_timestamp(xmin))::float8 as finished
            from load_orders where id=any(%s) order by id""",
                (keys,),
            )
            .fetchall()
        )
    url = "http://" + endpoint(compose, "carrier", 8080)
    calls = (await http.get(url + "/calls")).raise_for_status().json()
    for row in orders:
        row["calls"] = calls.get(row["id"], 0)
    data = {
        "engine": engine,
        "batch": batch,
        "count": count,
        "delay_ms": args.delay_ms,
        "start": start,
        "requests": requests,
        "orders": orders,
        "samples": samples,
    }
    (folder / (name + ".json")).write_text(json.dumps(data))
    result = summarize(data)
    logger.info(
        "%.2f orders/s, commit percentiles (ms) %s, peak %.1f MiB",
        result["orders_s"],
        result["commit_ms"],
        result["resources"]["peak_mib"],
    )
    return result


async def run(compose: list[str], args: argparse.Namespace, folder: Path) -> None:
    """Run the selected scenario and collect its results."""
    config = vars(args).copy()
    config["worker"] = output(
        *compose,
        "exec",
        "-T",
        "worker",
        "queuecumber",
        "--version",
    )
    if args.queuecumber_only:
        with psycopg.connect(dsn(compose, "journal")) as journal:
            slots = journal.execute(
                "select slots from queuecumber.worker_sessions where active and ready",
            ).fetchall()
            expected = (args.processes or 2) * args.slots_per_process
            if len(slots) != 1 or slots[0][0].get("async_io") != expected:
                msg = f"Unexpected registered pools: {slots}"
                raise RuntimeError(msg)
            config["slots"] = slots[0][0]
    config["docker"] = output(
        "docker",
        "info",
        "--format",
        "{{.Architecture}} {{.NCPU}} {{.MemTotal}}",
    )
    config["versions"] = output(
        *compose,
        "exec",
        "-T",
        "intake",
        "python",
        "-c",
        "import sys,importlib.metadata as m;print(sys.version, {p:m.version(p) "
        'for p in ("fastapi","prefect","sqlalchemy","psycopg")})',
    )
    with psycopg.connect(dsn(compose, "orders")) as db:
        db.execute(SCHEMA)
        config["postgres"] = db.info.parameter_status("server_version")
    summary = folder / "summary.json"
    summary.write_text(json.dumps({"status": "incomplete", "config": config}, indent=2))
    results = []
    url = "http://" + endpoint(compose, "intake", 8000)
    async with httpx.AsyncClient(base_url=url, timeout=60, trust_env=False) as http:
        active = (
            ["queuecumber"] if args.queuecumber_only else ["queuecumber", "prefect"]
        )
        for engine in active:
            warmup = Scenario(
                engine,
                16 if args.processes else 2,
                1,
                "warmup-" + engine,
            )
            await burst(http, compose, args, folder, warmup)
        for rep in range(args.repeats):
            for batch in (1, args.batch):
                engines = active.copy()
                if (rep + (batch > 1)) % 2:
                    engines.reverse()
                for engine in engines:
                    name = f"round-{rep + 1}-{batch}-{engine}"
                    scenario = Scenario(engine, args.count, batch, name)
                    results.append(await burst(http, compose, args, folder, scenario))
                    summary.write_text(
                        json.dumps(
                            {
                                "status": "incomplete",
                                "config": config,
                                "results": results,
                            },
                            indent=2,
                        ),
                    )
    summary.write_text(
        json.dumps(
            {"status": "complete", "config": config, "results": results},
            indent=2,
        ),
    )


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--processes",
        type=int,
        choices=(1, 2, 4, 8),
        help="Run Queuecumber alone with this many async_io processes in one worker",
    )
    parser.add_argument(
        "--slots-per-process",
        type=int,
        choices=range(1, 17),
        default=1,
        help="Async slots per Python process for Queuecumber-only measurements",
    )
    parser.add_argument(
        "--queuecumber-only",
        action="store_true",
        help="Repeat the Queuecumber side with the original two-order warmup",
    )
    parser.add_argument("--count", type=int, default=400)
    parser.add_argument("--batch", type=int, default=10)
    parser.add_argument("--delay-ms", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=12)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.slots_per_process > 1 and args.processes is None:
        args.processes = 2
    args.queuecumber_only |= args.processes is not None
    if (args.processes or 2) * args.slots_per_process > MAX_ASYNC_SLOTS:
        parser.error("Use at most 16 async slots per worker")
    if not (
        MIN_BATCH <= args.batch <= MAX_BATCH
        and args.count >= args.batch
        and args.count % args.batch == 0
        and 1 <= args.concurrency <= MAX_CONCURRENCY
        and args.repeats >= 1
        and 0 <= args.delay_ms <= MAX_DELAY_MS
    ):
        parser.error(
            "Use a positive multiple of batch (2-20), 1-50 clients, 0-5000 ms "
            "delay and positive repeats",
        )
    return args


def main() -> None:
    """Run the example with its configured dependencies."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    args = _arguments()
    project = "qcorders" + uuid4().hex[:12]
    folder = Path("reports") / project
    folder.mkdir(parents=True)
    logger.info("Reports in %s", folder)
    docker = shutil.which("docker")
    if not docker:
        msg = "Docker is required to start the benchmark"
        raise FileNotFoundError(msg)
    compose = [
        docker,
        "compose",
        "-p",
        project,
        "-f",
        "examples/compose.yaml",
        "-f",
        "examples/benchmark/orders/compose.yaml",
        "--profile",
        "benchmark",
    ]
    if args.queuecumber_only:
        async_io = {"processes": args.processes or 2, "slots": args.slots_per_process}
        pools = {"workflow": 1, "async_io": async_io, "isolated": 1}
        override = folder / "pools.json"
        override.write_text(
            json.dumps(
                {
                    "services": {
                        "intake": {"environment": {"DEMO_QUEUECUMBER_ONLY": "true"}},
                        "worker": {
                            "environment": {"QUEUECUMBER_POOLS": json.dumps(pools)},
                        },
                    },
                },
            ),
        )
        compose.extend(["-f", str(override.resolve())])
    with (folder / "compose.log").open("w") as log:

        def dc(*options: str, check: bool = True) -> None:
            # All subcommands are fixed by the launcher.
            subprocess.run(  # noqa: S603
                [*compose, *options],
                stdout=log,
                stderr=subprocess.STDOUT,
                check=check,
                timeout=1200,
            )

        try:
            dc("build", "worker", "intake")
            up = ("up", "-d", "--wait", "--wait-timeout", "210")
            if args.queuecumber_only:
                dc(*up, "orders", "worker", "carrier")
                dc(*up, "--no-deps", "intake")
            else:
                dc(*up, "intake")
            asyncio.run(run(compose, args, folder))
        finally:
            dc("logs", check=False)
            dc("down", "-v", "--remove-orphans", check=False)
            # Only remove images named for this generated project ID.
            subprocess.run(  # noqa: S603
                [docker, "image", "rm", project + "-worker", project + "-orders"],
                check=False,
                stdout=log,
                stderr=subprocess.STDOUT,
            )


if __name__ == "__main__":
    main()
