# SPDX-FileCopyrightText: Queuecumber contributors

"""Managed source matrix. Run in isolated Docker projects, never on a supplied DSN."""

from __future__ import annotations

import argparse
import json
import math
import platform
import re
import shutil
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from psycopg.types.json import Jsonb

from tests.subscriptions.lab import (
    APP,
    BIN,
    ROOT,
    brokers,
    command,
    compose,
    connect,
    database,
    docker,
    manifest,
    op,
    producer,
    wait_for,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    import psycopg

MODES = (
    "B0",
    "B1",
    "B2",
    "I1",
    "I2",
    "I3",
    "F",
    "M",
    "D",
    "P",
    "R-rotate",
    "R-broker",
    "R-owner",
)
SIZES = {"B0": 0, "B1": 0, "B2": 0, "I1": 1, "I2": 10}
IMAGES = ("qc-ms:039e69d", "qc-ms:ms")
WORKERS = 5
WORKFLOW_RATE = 25
SQL_STATS = """
select case
 when query ilike '%update subscription_owners x set lease_until%' then 'renew'
 when query ilike '%update subscription_owners x set state%' then 'status'
 when query ilike '%update subscription_owners set epoch%' then 'claim'
 when query ilike '%select y.* from subscriptions y%' then 'discovery'
 when query ilike '%queuecumber.subscription_dispatch(%' then 'dispatch'
 when query ilike '%queuecumber.subscription_worker(%' then 'reader_control'
 when query ilike '%queuecumber.runtime(%' then 'scheduler'
 when toplevel then 'other' else 'nested' end as category,
 sum(calls)::bigint,sum(rows)::bigint,round(sum(total_exec_time)::numeric,3)::float
 from public.pg_stat_statements
 where query not ilike '%public.pg_stat_statements%' group by 1
"""


def percentiles(values: list[float]) -> dict[str, float | None]:
    """Report each tail independently, keeping null for an absent sample."""
    data = sorted(values)
    return {
        f"p{p}": data[math.ceil(len(data) * p / 100) - 1] if data else None
        for p in (50, 95, 99)
    }


def sql(db: psycopg.Connection, q: str, *args: object) -> Any:  # noqa: ANN401
    """Return one scalar without retaining parameterized SQL."""
    return db.execute(q, args or None).fetchone()[0]


def snapshot(workers: list[str], env: dict) -> dict:
    """Record process and cgroup counters without retaining arbitrary telemetry."""
    probe = Path(__file__).with_name("memory_probe.py").read_text()

    def sample(name: str) -> dict:
        return json.loads(
            docker("exec", name, "python", "-c", probe, "--subscriptions"),
        )

    with ThreadPoolExecutor(WORKERS) as pool:
        stats = dict(zip(workers, pool.map(sample, workers), strict=True))
    stats["postgres_cpu_us"] = int(
        docker("exec", env["QC_DB_NAME"], "cat", "/sys/fs/cgroup/cpu.stat").split()[1],
    )
    return stats


def metrics(samples: dict) -> Counter:
    """Merge actual bucket counts instead of averaging worker percentiles."""
    totals = Counter()
    for name, row in samples.items():
        if name == "postgres_cpu_us":
            continue
        for line in row["metrics"]:
            label, n = line.rsplit(" ", 1)
            totals[label] += int(n)
    return totals


def bins(first: dict, last: dict) -> dict:
    """Convert sparse cumulative buckets to per-bucket deltas."""

    def expand(sample: dict) -> Counter:
        counts = Counter()
        for name, row in sample.items():
            if name == "postgres_cpu_us":
                continue
            for kind in ("ack", "commit"):
                prev = 0
                for line in row["metrics"]:
                    match = re.fullmatch(
                        r"queuecumber_subscription_"
                        + kind
                        + r'_us_bucket\{le="(\d+)"\} (\d+)',
                        line,
                    )
                    if match:
                        upper, n = map(int, match.groups())
                        counts[kind, upper] += n - prev
                        prev = n
        return counts

    counts = expand(last) - expand(first)
    return {
        kind: percentiles(
            [upper for (k, upper), n in counts.items() if k == kind for _ in range(n)],
        )
        for kind in ("ack", "commit")
    }


def start(
    db: psycopg.Connection,
    defs: dict,
    workflow: str,
    key: str,
    phase: str,
) -> None:
    """One transaction per independent workflow, fixed admission rate."""
    run = str(uuid4())
    req = {
        "namespace": "cloud",
        "tenant": "test",
        "workflow": workflow,
        "registration": defs[workflow]["registration"],
        "key": run,
        "run": run,
        "input": phase,
        "workflow_id": key,
    }
    sql(db, "select apply('start',%s)", Jsonb(req))


def control(env: dict, defs: dict, phase: str, begin: float, duration: int) -> None:
    """Drive the same control stream in every workflow case."""
    with connect(env) as db:
        for i in range(duration * WORKFLOW_RATE):
            due = begin + i / WORKFLOW_RATE
            time.sleep(max(0, due - time.monotonic()))
            start(db, defs, "probe", str(uuid4()), phase)


def provision(env: dict, ports: list[int], n: int) -> None:
    """Provision persistent queues before any readers exist."""
    for side, port in enumerate(ports):
        conn = producer(env, port)
        try:
            ch = conn.channel()
            for i in range(side, n, 2):
                ch.queue_declare(f"q{i:03}", durable=True)
        finally:
            conn.close()


def traffic(
    env: dict,
    port: int,
    side: int,
    mode: str,
    phase: str,
    begin: float,
    duration: int,
) -> tuple[int, int, set[tuple[str, str]]]:
    """Round robin. A D duplicate reuses the same source and event key."""
    conn = producer(env, port)
    expected = set()
    sent = hits = 0
    try:
        ch = conn.channel()
        ch.confirm_delivery()
        rate = 500 if mode in ("F", "M", "H") else 50
        for i in range(duration * rate):
            time.sleep(max(0, begin + i / rate - time.monotonic()))
            hit = mode != "F" and (mode != "M" or i % 100 == (i // 100) % 50)
            n = i - 1 if mode == "D" and i % 10 == 9 else i
            index = n % 50 * 2 + side
            name = f"q{index:03}"
            eid = f"{phase}-{side}-{n}"
            size = 1024
            if mode == "P":
                size *= (1, 16, 64)[min(i * 3 // (duration * rate), 2)]
            raw = (
                json.dumps({"id": eid, "match": hit, "value": "observed"})
                .encode()
                .ljust(size)
            )
            ch.basic_publish("", name, raw, mandatory=True)
            sent += 1
            if hit:
                expected.add((name, eid))
                hits += 1
    finally:
        conn.close()
    return sent, hits, expected


def upsert(db: psycopg.Connection, plan: dict, version: str) -> dict:
    """Manage a real instance for each of the 100 queues."""
    name = plan["name"]
    node = "east" if int(name[1:]) % 2 == 0 else "west"
    endpoint = {"host": node, "port": 5672, "virtual_host": "/", "tls_profile": "local"}
    config = {
        "endpoint": endpoint,
        "credential": {"kind": "ref", "id": "lab", "version": version},
        "metadata": {},
    }
    result = op(
        db,
        "upsert",
        namespace="cloud",
        tenant="test",
        id=name,
        name=name,
        version="1",
        config=config,
        plan=plan,
        request_id=str(uuid4()),
    )
    assert result.get("changed"), result
    return {
        "namespace": "cloud",
        "tenant": "test",
        "name": name,
        "id": name,
        "targets": ["inbox"],
        "endpoint": endpoint,
        "allow_plain": True,
        "secret_id": "lab",
        "versions": {"one": "/lab/password", "two": "/lab/password"},
    }


@contextmanager
def cluster(
    path: Path,
    env: dict,
    network: str,
    mode: str,
    count: int,
) -> Iterator[list[str]]:
    """One build, five independently limited processes with one executor each."""
    env = env.copy()
    env["QUEUECUMBER_DSN"] = (
        env["QUEUECUMBER_DSN"].split("@")[0] + "@journal:5432/postgres"
    )
    env.update(
        QUEUECUMBER_LISTEN_DSN=env["QUEUECUMBER_DSN"],
        QUEUECUMBER_POOLS='{"workflow":1}',
        QUEUECUMBER_LOG_STORAGE_ENABLED="0",
        QUEUECUMBER_DB_POOL_SIZE="8",
        QUEUECUMBER_SUBSCRIPTION_CAPACITY="32" if mode == "R-owner" else "20",
    )
    if count:
        env.update(
            QUEUECUMBER_CATALOG_FILE="/lab/catalog",
            QUEUECUMBER_SUBSCRIPTION_POLICY="/lab/policy",
        )
    flags = [
        "--network",
        network,
        "--cpus",
        "1",
        "--memory",
        "640m",
        "-v",
        f"{path}:/lab:ro",
        "-w",
        "/lab",
        *(
            v
            for k in env
            if k.startswith("QUEUECUMBER_") or k == "QC_DEFINITIONS"
            for v in ("-e", k)
        ),
    ]
    image = IMAGES[int(mode != "B0")]
    workers = []
    try:
        if mode == "B0":
            docker(
                "run",
                "--rm",
                *flags,
                image,
                "queuecumber",
                "db",
                "migrate",
                env=env,
            )
        for i in range(WORKERS):
            name = env["QC_LAB_PROJECT"] + "w" + str(i)
            docker(
                "run",
                "-d",
                "--name",
                name,
                *flags,
                "-e",
                "NODE=" + name,
                image,
                env=env,
            )
            workers.append(name)
        yield workers
    finally:
        if workers:
            docker("stop", "-t", "10", *workers, check=False)
            docker("rm", *workers, check=False)


def wal(db: psycopg.Connection) -> int:
    """Snapshot WAL position."""
    return int(sql(db, "select pg_current_wal_insert_lsn()-'0/0'::pg_lsn"))


def round_trips(db: psycopg.Connection) -> dict:
    """Measure host to journal latency on one established client connection."""
    times = []
    for _ in range(25):
        started = time.perf_counter_ns()
        sql(db, "select 1")
        times.append((time.perf_counter_ns() - started) / 1e6)
    return percentiles(times)


def waiting(db: psycopg.Connection) -> int:
    """Sample blocked transactions without storing SQL text."""
    return sql(db, "select count(*) from pg_stat_activity where wait_event_type='Lock'")


def sql_profile(db: psycopg.Connection) -> dict:
    """Separate top level SQL from nested updates."""
    return {
        key: {"calls": calls, "rows": rows, "ms": ms}
        for key, calls, rows, ms in db.execute(SQL_STATS)
    }


def workload(
    env: dict,
    db: psycopg.Connection,
    defs: dict,
    plans: list[dict],
    workers: list[str],
    ports: list[int],
    mode: str,
    seconds: int,
    phase: str,
) -> dict:
    """Run one observation window and recover from exactly one fault per R run."""
    measured = phase == "measure"
    active = mode in ("F", "M", "P", "D", "H")
    begin = time.monotonic() + 0.2
    distribution = []
    lock_samples = 0
    with ThreadPoolExecutor(4) as pool:
        jobs = []
        controls = mode in ("B0", "B1", "B2", "M", "H")
        flow = (
            pool.submit(control, env, defs, phase, begin, seconds) if controls else None
        )
        if active:
            jobs = [
                pool.submit(traffic, env, port, side, mode, phase, begin, seconds)
                for side, port in enumerate(ports)
            ]
        action = False
        restored = False
        transfer = []
        owner = None
        while time.monotonic() < begin + seconds:
            elapsed = time.monotonic() - begin
            if measured and not action and elapsed >= seconds / 3:
                action = True
                if mode == "R-rotate":
                    for plan in plans[:20]:
                        upsert(db, plan, "two")
                if mode == "R-broker":
                    compose(env, "exec", "-T", "east", "rabbitmqctl", "stop_app")
                if mode == "R-owner":
                    owner = sql(
                        db,
                        "select node from worker_sessions where id=(select session_id "
                        "from subscription_owners group by 1 order by count(*) desc "
                        "limit 1)",
                    )
                    dead = next(w for w in workers if w == owner)
                    workers.remove(dead)
                    docker("kill", dead)
                    docker("rm", dead)
                    lost = time.monotonic()
                if mode == "P":
                    db.execute("begin")
                    db.execute("select 1 from runs where workflow='inbox' for update")
                    until = time.monotonic() + 0.8
                    with connect(env) as observer:
                        while time.monotonic() < until:
                            lock_samples += waiting(observer)
                            time.sleep(min(0.05, max(0, until - time.monotonic())))
                    db.execute("commit")
            if (
                mode == "R-broker"
                and measured
                and elapsed >= seconds / 2
                and not restored
            ):
                compose(env, "exec", "-T", "east", "rabbitmqctl", "start_app")
                restored = True
            if plans:
                row = [
                    int(v[0])
                    for v in db.execute(
                        "select count(*) from subscription_public where "
                        "state='RUNNING' group by owner order by 1",
                    )
                ]
                distribution.append([round(elapsed, 3), row])
                if (
                    owner
                    and sum(row) == len(plans)
                    and not transfer
                    and not sql(
                        db,
                        "select count(*) from subscription_owners o "
                        "join worker_sessions w "
                        "on o.session_id=w.id where w.node=%s",
                        owner,
                    )
                ):
                    transfer.append(time.monotonic() - lost)
            lock_samples += waiting(db)
            time.sleep(min(0.5, max(0, begin + seconds - time.monotonic())))
        if flow:
            flow.result()
        results = [job.result() for job in jobs]
    actual = time.monotonic() - begin
    sent = sum(r[0] for r in results)
    hits = sum(r[1] for r in results)
    expected = set().union(*(r[2] for r in results))
    if owner:
        wait_for(
            lambda: (
                not sql(
                    db,
                    "select count(*) from subscription_owners o "
                    "join worker_sessions w on o.session_id=w.id where w.node=%s",
                    owner,
                )
            ),
            55,
        )
    if plans:
        wait_for(
            lambda: (
                sql(
                    db,
                    "select count(*) from subscription_public where state='RUNNING'",
                )
                == len(plans)
            ),
            55,
        )
    if controls:
        wait_for(
            lambda: (
                sql(
                    db,
                    "select count(*) from runs where workflow='probe' and "
                    "input=to_jsonb(%s::text) and closed_at is not null",
                    phase,
                )
                == seconds * WORKFLOW_RATE
            ),
            60,
        )
    if hits:
        wait_for(
            lambda: (
                sql(
                    db,
                    "select count(*) from signals where signal_id like %s",
                    "%" + phase + "-%",
                )
                == len(expected)
            ),
            90,
        )
    observed = {
        tuple(json.loads(x[0]))
        for x in db.execute(
            "select signal_id from signals where signal_id like %s",
            ("%" + phase + "-%",),
        )
    }
    assert observed == expected, (len(expected - observed), len(observed - expected))
    ms = [
        float(row[0])
        for row in db.execute(
            "select extract(epoch from (closed_at-eligible_at))*1000 from runs where "
            "workflow='probe' and status='SUCCEEDED' and input=to_jsonb(%s::text)",
            (phase,),
        )
    ]
    if controls:
        assert len(ms) == seconds * WORKFLOW_RATE, len(ms)
    if mode == "R-owner" and measured and not transfer:
        transfer.append(time.monotonic() - lost)
    return {
        "seconds": actual,
        "published": sent,
        "matches": hits,
        "unique": len(expected),
        "duplicates": hits - len(expected),
        "missing": len(expected - observed),
        "extra": len(observed - expected),
        "workflow_count": len(ms),
        "workflows_per_second": len(ms) / actual,
        "workflow_ms": percentiles(ms),
        "lock_samples": lock_samples,
        "distribution": distribution,
        "handover_seconds": transfer,
    }


def one(mode: str, duration: int, warmup: int, report: Path) -> dict:
    """Provision a fresh journal and collect one independent observation."""
    size = SIZES.get(mode, 100)
    count = max(1, size) if mode == "B2" else size
    with (
        tempfile.TemporaryDirectory(dir=report) as tmp,
        database(migrate=False, limited=True) as env,
    ):
        path = Path(tmp).resolve()
        path.chmod(0o755)
        env.update(QC_DEFINITIONS=str(count), QUEUECUMBER_APP="workload:app")
        shutil.copy(APP / "workload.py", path)
        env["QC_LAB_PROJECT"] = "qcms" + uuid4().hex[:8]
        with brokers(env, path) if size else nullcontext({}) as nodes:
            ports = [p[0] for p in nodes.values()]
            network = env["QC_LAB_PROJECT"] + "_default"
            if not nodes:
                docker("network", "create", network)
            docker(
                "network",
                "connect",
                "--alias",
                "journal",
                network,
                env["QC_DB_NAME"],
            )
            try:
                definition = manifest(env)
                if mode != "B0":
                    command(BIN, "db", "migrate", env=env)
                defs = definition["handlers"]
                plans = definition.get("subscriptions", [])[:size]
                if size:
                    provision(env, ports, size)
                    (path / "password").write_text(
                        json.dumps(
                            {"username": "lab", "password": env["QC_LAB_PASSWORD"]},
                        ),
                    )
                (path / "catalog").write_text(json.dumps(definition))
                with connect(env) as db:
                    entries = [upsert(db, plan, "one") for plan in plans]
                    if mode == "B2":
                        entries = [
                            {
                                "id": "*",
                                "name": "q000",
                                "namespace": "cloud",
                                "tenant": "test",
                                "endpoint": {
                                    "host": "east",
                                    "port": 5672,
                                    "virtual_host": "/",
                                    "tls_profile": "local",
                                },
                                "allow_plain": True,
                                "secret_id": "lab",
                                "targets": ["inbox"],
                            },
                        ]
                    (path / "policy").write_text(json.dumps({"bindings": entries}))
                    for plan in plans:
                        start(db, defs, "inbox", plan["name"], "inbox")
                    with cluster(path, env, network, mode, count) as workers:
                        wait_for(
                            lambda: (
                                sql(
                                    db,
                                    "select count(*) from worker_sessions where ready",
                                )
                                == WORKERS
                            ),
                            50,
                        )
                        if plans:
                            wait_for(
                                lambda: (
                                    sql(
                                        db,
                                        "select count(*) from subscription_public "
                                        "where state='RUNNING'",
                                    )
                                    == size
                                ),
                                60,
                            )
                        if count:
                            wait_for(
                                lambda: (
                                    sql(
                                        db,
                                        "select count(*) from "
                                        "subscription_capabilities",
                                    )
                                    == WORKERS
                                ),
                            )
                        opening = (
                            [
                                float(x[0])
                                for x in db.execute(
                                    "select extract(epoch from "
                                    "(connected_at-updated_at))*1000 from "
                                    "subscription_public",
                                )
                            ]
                            if plans
                            else []
                        )
                        workload(
                            env,
                            db,
                            defs,
                            plans,
                            workers,
                            ports,
                            mode,
                            warmup,
                            "warm",
                        )
                        if count:
                            wait_for(
                                lambda: (
                                    sql(
                                        db,
                                        "select count(*) from subscription_public "
                                        "where state='RUNNING'",
                                    )
                                    == size
                                ),
                                60,
                            )
                        rtt = round_trips(db)
                        before = snapshot(workers, env)
                        begin_wal = wal(db)
                        sql(db, "select public.pg_stat_statements_reset()")
                        result = workload(
                            env,
                            db,
                            defs,
                            plans,
                            workers,
                            ports,
                            mode,
                            duration,
                            "measure",
                        )
                        stats = sql_profile(db)
                        wal_bytes = wal(db) - begin_wal
                        after = snapshot(workers, env)
                        if size:
                            backlog = 0
                            for side, port in enumerate(ports):
                                conn = producer(env, port)
                                channel = conn.channel()
                                for i in range(side, size, 2):
                                    info = channel.queue_declare(
                                        f"q{i:03}",
                                        passive=True,
                                    ).method
                                    assert info.consumer_count == 1
                                    backlog += info.message_count
                                conn.close()
                            assert not backlog
                        source_count = (
                            "select count(*) from pg_stat_activity "
                            "where application_name like 'qc-sub-%'"
                        )
                        result.update(
                            network="Docker bridge, publishers on loopback",
                            host_journal_rtt_ms=rtt,
                            driver_python=platform.python_version(),
                            runtime_python=docker(
                                "exec",
                                workers[0],
                                "python",
                                "--version",
                            ),
                            runtime_version=docker(
                                "exec",
                                workers[0],
                                "queuecumber",
                                "--version",
                            ),
                            source_sessions=sql(db, source_count),
                            mode=mode,
                            workers=WORKERS,
                            instances=size,
                            broker_count=len(nodes),
                            control_rate=WORKFLOW_RATE,
                            opening_ms=percentiles(opening),
                            wal_bytes=wal_bytes,
                            sql=stats,
                            before=before,
                            after=after,
                            latency_us=bins(before, after),
                            pg_sessions=sql(
                                db,
                                "select count(*) from pg_stat_activity where "
                                "datname=current_database()",
                            ),
                            pg_version=sql(db, "show server_version"),
                            pg_cpu_seconds=(
                                after["postgres_cpu_us"] - before["postgres_cpu_us"]
                            )
                            / 1e6,
                        )
                        if plans:
                            result["rabbit_version"] = compose(
                                env,
                                "exec",
                                "-T",
                                "east",
                                "rabbitmqctl",
                                "version",
                            )
                            result["connections"] = sum(
                                int(ln.strip())
                                for node in ("east", "west")
                                for ln in compose(
                                    env,
                                    "exec",
                                    "-T",
                                    node,
                                    "rabbitmqctl",
                                    "list_connections",
                                    "--silent",
                                    "channels",
                                ).splitlines()
                                if ln.strip().isdigit()
                            )
                            assert result["connections"] == size
                            result["observed_renew_rows"] = sum(
                                v
                                for k, v in (metrics(after) - metrics(before)).items()
                                if "_renewed_total" in k
                            )
                            result["channel_opens"] = sql(
                                db,
                                "select sum(channel_generation)::bigint from "
                                "subscription_owners",
                            )
                            result["backlog"] = backlog
                            result["latest_open_ms"] = percentiles(
                                [
                                    float(v[0])
                                    for v in db.execute(
                                        "select extract(epoch from "
                                        "(connected_at-updated_at))*1000 from "
                                        "subscription_public where revision>1",
                                    )
                                ],
                            )
                        if mode in ("B1", "F"):
                            assert not stats.get("dispatch")
                            assert result["unique"] == 0
                        if mode == "F":
                            key = (
                                "queuecumber_subscription_ignored_total"
                                '{driver="rabbitmq"}'
                            )
                            assert (
                                metrics(after)[key] - metrics(before)[key]
                                == result["published"]
                            )
                        if mode == "H":
                            # Outside the timed window, wait one idle timeout
                            # plus a renewal tick and a little scheduling slack.
                            time.sleep(22)
                            result["sessions_after_idle"] = sql(db, source_count)
                        return result
            finally:
                docker("network", "disconnect", network, env["QC_DB_NAME"], check=False)
                if not nodes:
                    docker("network", "rm", network, check=False)


def main() -> None:
    """Keep raw observations even when a later gate fails."""
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--modes",
        nargs="+",
        choices=(*MODES, "H"),
        default=list(MODES),
    )
    timing = parser.add_mutually_exclusive_group()
    timing.add_argument("--smoke", action="store_true")
    timing.add_argument(
        "--quick",
        action="store_true",
        help="One short comparison window per mode",
    )
    parser.add_argument("--output", type=Path, default=ROOT / "reports/ms4/matrix")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(exist_ok=True, parents=True)
    image_ids = {
        tag: docker("image", "inspect", "--format", "{{.Id}}", tag) for tag in IMAGES
    }
    warmup = 2 if args.smoke else 10 if args.quick else 60
    for rep in range(1 if args.smoke or args.quick else 3):
        for mode in args.modes:
            name = output / f"{mode}-{rep}.json"
            if name.exists():
                prev = json.loads(name.read_bytes())
                tag = IMAGES[int(mode != "B0")]
                if (
                    prev["resources"]["warmup_seconds"] != warmup
                    or prev["image_id"] != image_ids[tag]
                ):
                    msg = f"{name.name} is incompatible. Use a fresh directory."
                    raise ValueError(msg)
                continue
            print(time.strftime("%FT%T"), name.name, flush=True)
            duration = 6 if args.smoke else 300
            if args.quick:
                duration = 54 if mode == "R-owner" else 45
            data = one(mode, duration, warmup, output)
            data["smoke"] = args.smoke or args.quick
            data["resources"] = {
                "worker_cpus": 1,
                "memory_mib": 640,
                "pg_cpus": 3,
                "pg_memory_mib": 2048,
                "broker_cpus": 1,
                "broker_memory_mib": 1024,
                "executor_slots": 1,
                "log_storage": False,
                "pool_size": 8,
                "ack_prefetch": 1,
                "max_open": 8,
                "body_limit": 1024 * 1024,
                "dispatch_pool": 4,
                "control_pool": 1,
                "renew_seconds": 5,
                "control_batch": 1,
                "warmup_seconds": warmup,
            }
            data["docker"] = docker(
                "info",
                "--format",
                "{{.Architecture}} {{.NCPU}} {{.MemTotal}} {{.ServerVersion}}",
            )
            data["repeat"] = rep
            data["image_id"] = docker(
                "image",
                "inspect",
                "--format",
                "{{.Id}}",
                IMAGES[int(mode != "B0")],
            )
            if data["image_id"] != image_ids[IMAGES[int(mode != "B0")]]:
                msg = "Worker image changed during measurement"
                raise RuntimeError(msg)
            tmp = name.with_suffix(".tmp")
            tmp.write_text(json.dumps(data, indent=2, allow_nan=False))
            tmp.replace(name)
            print(
                name.name,
                data["workflow_ms"],
                data["published"],
                data["unique"],
                flush=True,
            )


if __name__ == "__main__":
    main()
