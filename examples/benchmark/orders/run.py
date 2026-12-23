# SPDX-FileCopyrightText: Queuecumber contributors

"""Burst orders into FastAPI and reconcile every request with both databases."""

import argparse
import asyncio
import json
import logging
import shutil
import subprocess
import tarfile
import time
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from examples.benchmark.orders import pool_study
from examples.benchmark.orders.check import review
from examples.benchmark.orders.report import compare
from examples.benchmark.orders.resources import monitor, output
from examples.benchmark.orders.stats import summarize

logger = logging.getLogger(__name__)
MIN_BATCH = 2
MAX_ASYNC_SLOTS = 16
MAX_BATCH = 20
MAX_CONCURRENCY = 50
MAX_DELAY_MS = 5000
MAX_ORDER_CONNECTIONS = 64
TARGETS = json.loads(Path(__file__).with_name("targets.json").read_text())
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


async def wait_for_runs(
    db: psycopg.Connection,
    engine: str,
    ids: list[str],
) -> list[dict]:
    """Poll until all submitted runs have completed."""
    if engine == "procrastinate":
        sql = (
            "select status::text, count(*) from procrastinate_jobs "
            "where id=any(%s::bigint[]) group by 1"
        )
        success = "succeeded"
        detail = """
          select j.id::text as run_id, j.status::text as state,
            extract(epoch from min(e.at) filter(where e.type='deferred'))::float8
              as submitted,
            extract(epoch from min(e.at) filter(where e.type='started'))::float8
              as started,
            extract(epoch from max(e.at) filter(where e.type='succeeded'))::float8
              as finished
          from procrastinate_jobs j join procrastinate_events e on e.job_id=j.id
          where j.id=any(%s::bigint[]) group by j.id order by j.id
        """
    elif engine == "prefect":
        sql = (
            "select state_type::text, count(*) from flow_run where "
            "id=any(%s::uuid[]) group by 1"
        )
        success = "COMPLETED"
        detail = """
          select id::text as run_id, state_type::text as state,
                 extract(epoch from created)::float8 as submitted,
                 extract(epoch from start_time)::float8 as started,
                 extract(epoch from end_time)::float8 as finished
          from flow_run where id=any(%s::uuid[]) order by id
        """
    else:
        sql = (
            "select status, count(*) from queuecumber.runs where "
            "run_id=any(%s::uuid[]) group by 1"
        )
        success = "SUCCEEDED"
        detail = """
          select run_id::text, status as state,
                 extract(epoch from eligible_at)::float8 as submitted,
                 extract(epoch from started_at)::float8 as started,
                 extract(epoch from closed_at)::float8 as finished
          from queuecumber.runs where run_id=any(%s::uuid[]) order by run_id
        """
    async with asyncio.timeout(90 + 5 * len(ids)):
        while True:
            states = dict(db.execute(sql, (ids,)).fetchall())
            if states == {success: len(ids)}:
                return (
                    db.cursor(row_factory=dict_row).execute(detail, (ids,)).fetchall()
                )
            if set(states) & {
                "failed",
                "cancelled",
                "aborted",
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
    orchestrator = dsn(compose, "prefect-db" if engine == "prefect" else "journal")
    with (
        psycopg.connect(business, autocommit=True) as db,
        psycopg.connect(orchestrator, autocommit=True) as backend,
    ):
        async with monitor(
            compose,
            engine,
            {"orders": db, "backend": backend},
            args.workers,
        ) as samples:
            clock = db.execute(
                "select extract(epoch from clock_timestamp())::float8 as t",
            ).fetchone()
            if clock is None:
                msg = "Missing database timestamp"
                raise RuntimeError(msg)
            start = clock[0]
            requests = await asyncio.gather(*(accept(g) for g in groups))
            runs = await wait_for_runs(backend, engine, [r["run_id"] for r in requests])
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
        "runs": runs,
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


def _worker_config(compose: list[str], args: argparse.Namespace, config: dict) -> None:
    config["worker"] = output(
        *compose,
        "exec",
        "-T",
        "worker",
        "queuecumber",
        "--version",
    )
    config["worker_python"] = output(
        *compose,
        "exec",
        "-T",
        "worker",
        "python",
        "--version",
    )
    with psycopg.connect(dsn(compose, "journal")) as journal:
        slots = journal.execute(
            "select slots from queuecumber.worker_sessions where active and ready",
        ).fetchall()
        expected = (args.processes or 2) * args.slots_per_process
        if len(slots) != (args.workers or 1) or any(
            row[0].get("async_io") != expected for row in slots
        ):
            msg = f"Unexpected registered pools: {slots}"
            raise RuntimeError(msg)
        config["slots"] = slots[0][0]


def _configuration(compose: list[str], args: argparse.Namespace) -> dict:
    config = vars(args).copy()
    config["targets"] = TARGETS
    if args.workers:
        config["pool_targets"] = pool_study.TARGETS
    if args.procrastinate_only:
        config["worker"] = output(
            *compose,
            "exec",
            "-T",
            "queued",
            "python",
            "-c",
            "import importlib.metadata as m;print(m.version('procrastinate'))",
        )
        config["worker_python"] = output(
            *compose,
            "exec",
            "-T",
            "queued",
            "python",
            "--version",
        )
    elif not args.prefect_only:
        _worker_config(compose, args, config)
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
    return config


def _check_logs(compose: list[str], folder: Path) -> None:
    """Reconcile the budget outside the timed interval, including warmup."""
    with (
        psycopg.connect(dsn(compose, "journal")) as db,
        db.cursor(row_factory=dict_row) as cursor,
    ):
        row = cursor.execute(
            """
            select s.*, b.* from queuecumber.log_storage s cross join lateral (
                select count(*) as buffers, count(*) filter(where evicted) as markers,
                       coalesce(sum(octet_length(entries::text)),0) as measured
                from queuecumber.log_buffers
            ) b
            """,
        ).fetchone()
        if row is None or row["bytes"] != row["measured"]:
            msg = f"Log accounting mismatch: {row}"
            raise RuntimeError(msg)
        if not row["max_bytes"] and row["buffers"]:
            msg = "Disabled logging stored attempt buffers"
            raise RuntimeError(msg)
        (folder / "logs.json").write_text(json.dumps(row, indent=2))


async def run(compose: list[str], args: argparse.Namespace, folder: Path) -> None:
    """Run the selected scenario and collect its results."""
    config = _configuration(compose, args)
    summary = folder / "summary.json"
    summary.write_text(json.dumps({"status": "incomplete", "config": config}, indent=2))
    results = []
    url = "http://" + endpoint(compose, "intake", 8000)
    async with httpx.AsyncClient(base_url=url, timeout=60, trust_env=False) as http:
        active = ["queuecumber", "prefect"]
        if args.queuecumber_only:
            active = ["queuecumber"]
        elif args.prefect_only:
            active = ["prefect"]
        elif args.procrastinate_only:
            active = ["procrastinate"]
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
    if args.log_max_size is not None:
        _check_logs(compose, folder)
    summary.write_text(
        json.dumps(
            {"status": "complete", "config": config, "results": results},
            indent=2,
        ),
    )


def _validate_workers(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
) -> None:
    if args.pool_study and (
        args.compare_to
        or args.workers
        or args.processes
        or args.queuecumber_only
        or args.prefect_only
        or any(
            vars(args)[key] != value
            for key, value in pool_study.TARGETS["profile"].items()
        )
    ):
        parser.error("--pool-study uses its own worker layouts and fixed profile")
    if args.order_pool_size is not None and not args.workers:
        parser.error("--order-pool-size requires --workers")
    if args.workers:
        if args.order_pool_size is None:
            args.order_pool_size = pool_study.SIZE
        if (
            args.workers * (args.processes or 2) * max(1, args.order_pool_size)
            > MAX_ORDER_CONNECTIONS
        ):
            parser.error(
                "Configure at most 64 pooled order connections across all executors",
            )


def _validate_engines(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
) -> None:
    if args.procrastinate_only or args.prefect_only:
        if args.workers or args.compare_to or args.pool_study or args.queuecumber_only:
            parser.error("Choose a single backend for a process comparison")
        if args.procrastinate_only and args.prefect_only:
            parser.error("Choose one backend")
        if args.prefect_only and args.slots_per_process != 1:
            parser.error("A Process flow run uses one process")
    else:
        args.queuecumber_only |= args.processes is not None or args.workers is not None


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--pool-study",
        action="store_true",
        help="Compare the order pool and scale workers and executor processes",
    )
    parser.add_argument(
        "--compare-to",
        help="Run the fixed profile against this release, the candidate and Prefect",
    )
    parser.add_argument(
        "--revision",
        help="Build services from this trusted local Git revision",
    )
    parser.add_argument(
        "--procrastinate-only",
        action="store_true",
        help="Run Procrastinate with one or more worker processes",
    )
    parser.add_argument(
        "--prefect-only",
        action="store_true",
        help="Run the Process deployment alone",
    )
    parser.add_argument(
        "--workers",
        type=int,
        choices=(1, 2, 4, 8),
        help="Scale Rust workers and sample each worker's local PostgreSQL metrics",
    )
    parser.add_argument(
        "--order-pool-size",
        type=int,
        choices=range(9),
        help="With --workers, set order connections per executor (0 disables reuse)",
    )
    parser.add_argument(
        "--processes",
        type=int,
        choices=(1, 2, 4, 8),
        help="Number of Queuecumber or Procrastinate processes or Prefect flow limit",
    )
    parser.add_argument(
        "--slots-per-process",
        type=int,
        choices=range(1, 17),
        default=1,
        help="Async slots per Queuecumber or Procrastinate process",
    )
    parser.add_argument(
        "--queuecumber-only",
        action="store_true",
        help="Repeat the Queuecumber side with the original two-order warmup",
    )
    parser.add_argument(
        "--log-max-size",
        help="Set the journal log budget in a Queuecumber-only run, e.g. 64KiB or 0",
    )
    for name, value in TARGETS["profile"].items():
        parser.add_argument("--" + name.replace("_", "-"), type=int, default=value)
    args = parser.parse_args()
    if args.slots_per_process > 1 and args.processes is None:
        args.processes = 2
    _validate_workers(args, parser)
    _validate_engines(args, parser)
    if args.log_max_size is not None and not args.queuecumber_only:
        parser.error("--log-max-size requires --queuecumber-only")
    if args.compare_to and (
        args.queuecumber_only
        or args.prefect_only
        or any(vars(args)[key] != value for key, value in TARGETS["profile"].items())
    ):
        parser.error("--compare-to requires the default profile and all backends")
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


def _commit(ref: str) -> str:
    return output("git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}")


def _wait_for_workers(compose: list[str], expected: int) -> None:
    with psycopg.connect(dsn(compose, "journal"), autocommit=True) as db:
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            row = db.execute("select count(*) from procrastinate_workers").fetchone()
            if row and row[0] == expected:
                return
            time.sleep(0.25)
    msg = f"Expected {expected} registered Procrastinate workers"
    raise TimeoutError(msg)


def _overrides(compose: list[str], folder: Path, args: argparse.Namespace) -> None:
    if args.log_max_size is not None:
        policy = {"environment": {"QUEUECUMBER_LOG_MAX_SIZE": args.log_max_size}}
        budget = folder / "log-policy.json"
        budget.write_text(json.dumps({"services": {"migrate": policy}}))
        compose.extend(["-f", str(budget.resolve())])
    if args.procrastinate_only:
        compose.extend(["--profile", "procrastinate"])
        command = (
            f"python -m examples.benchmark.orders.queued {args.slots_per_process} & "
        )
        override = folder / "procrastinate.json"
        services = {
            "intake": {"environment": {"DEMO_PROCRASTINATE_ONLY": "true"}},
            "queued": {
                "command": ["bash", "-ec", command * (args.processes or 2) + "wait -n"],
            },
        }
        override.write_text(json.dumps({"services": services}))
        compose.extend(["-f", str(override.resolve())])
    elif args.prefect_only and args.processes:
        override = folder / "prefect.json"
        prefect = [
            "prefect",
            "worker",
            "start",
            "--pool",
            "quotes",
            "--type",
            "process",
            "--limit",
            str(args.processes),
            "--with-healthcheck",
        ]
        override.write_text(json.dumps({"services": {"process": {"command": prefect}}}))
        compose.extend(["-f", str(override.resolve())])
    elif args.queuecumber_only:
        async_io = (
            {"processes": args.processes, "slots": args.slots_per_process}
            if args.processes
            else 2
        )
        pools = {"workflow": 1, "async_io": async_io, "isolated": 1}
        worker_env = {"QUEUECUMBER_POOLS": json.dumps(pools)}
        if args.workers:
            worker_env.update(
                QUEUECUMBER_HTTP="0.0.0.0:8080",
                DEMO_ORDER_POOL_SIZE=str(args.order_pool_size),
            )
        override = folder / "pools.json"
        override.write_text(
            json.dumps(
                {
                    "services": {
                        "intake": {"environment": {"DEMO_QUEUECUMBER_ONLY": "true"}},
                        "worker": {
                            "environment": worker_env,
                            "ports": ["127.0.0.1::8080"] if args.workers else [],
                        },
                    },
                },
            ),
        )
        compose.extend(["-f", str(override.resolve())])


def _launch(args: argparse.Namespace) -> Path:
    project = "qcorders" + uuid4().hex[:12]
    folder = Path("reports") / project
    folder.mkdir(parents=True)
    logger.info("Reports in %s", folder)
    docker = shutil.which("docker")
    if not docker:
        msg = "Docker is required to start the benchmark"
        raise FileNotFoundError(msg)
    root = Path.cwd()
    if args.revision:
        root = folder.resolve() / "source"
        archive = folder / "source.tar"
        output("git", "archive", "-o", str(archive), args.revision)
        with tarfile.open(archive) as source:
            source.extractall(root, filter="data")
        archive.unlink()
    compose = [
        docker,
        "compose",
        "-p",
        project,
        "-f",
        str(root / "examples/compose.yaml"),
        "-f",
        str(root / "examples/benchmark/orders/compose.yaml"),
        "--profile",
        "benchmark",
    ]
    _overrides(compose, folder, args)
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
                dc(
                    *up,
                    "--scale",
                    f"worker={args.workers or 1}",
                    "orders",
                    "worker",
                    "carrier",
                )
                dc(*up, "--no-deps", "intake")
            elif args.procrastinate_only:
                dc(*up, "orders", "journal", "carrier")
                dc(
                    "run",
                    "--rm",
                    "--no-deps",
                    "queued",
                    "python",
                    "-c",
                    "from examples.benchmark.orders.queued import app\n"
                    "with app.open(): app.schema_manager.apply_schema()",
                )
                dc(*up, "--no-deps", "queued")
                _wait_for_workers(compose, args.processes or 2)
                dc(*up, "--no-deps", "intake")
            elif args.prefect_only:
                dc(*up, "orders", "process", "carrier")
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
    return folder


def _run_study(args: argparse.Namespace) -> None:
    reports = []
    args.queuecumber_only = True
    for workers, processes, size in pool_study.LAYOUTS:
        args.workers = workers
        args.processes = processes
        args.order_pool_size = size
        reports.append(compare(_launch(args)))
    result = pool_study.review(reports)
    path = Path("reports") / reports[0]["run"] / "pool-study.json"
    path.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    logger.info("Pool study in %s", path)
    if not result["passed"]:
        logger.error("Failed checks: %s", result["failures"])
        raise SystemExit(1)


def main() -> None:
    """Run a single experiment or a complete release comparison."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    args = _arguments()
    if not args.compare_to:
        if args.revision:
            args.revision = _commit(args.revision)
        if args.pool_study:
            _run_study(args)
        else:
            _launch(args)
        return
    baseline = _commit(args.compare_to)
    candidate = _commit(args.revision or "HEAD")
    if baseline == candidate:
        msg = "Release and candidate must be distinct commits"
        raise ValueError(msg)
    args.queuecumber_only = True
    args.revision = baseline
    old = compare(_launch(args))
    args.revision = candidate
    folder = _launch(args)
    new = compare(folder)
    args.queuecumber_only = False
    args.prefect_only = True
    result = review(new, old, compare(_launch(args)))
    path = folder / "comparison.json"
    path.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    logger.info("Comparison in %s", path)
    for case in result["cases"]:
        for check in case["checks"]:
            if not check["passed"]:
                logger.error("Batch %d failed: %s", case["batch"], check)
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
