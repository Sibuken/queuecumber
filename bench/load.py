# SPDX-FileCopyrightText: Queuecumber contributors

"""Open-loop SDK generator for the release lab (AC-706)."""

import asyncio
import json
import math
import sys
import time
from datetime import datetime
from typing import TYPE_CHECKING, NamedTuple

from sqlalchemy.ext.asyncio import create_async_engine

from bench.limits import (
    MAX_SEARCH_RATE,
    ROLLOUT_MINUTE,
    SOAK_MINUTES,
    SOAK_SECONDS,
    WORKER_LOSS_MINUTE,
)
from bench.pg_stats import SNAPSHOT
from examples.lab.release import app, empty, release, timer_probe
from queuecumber.client import Client
from tests.release.lab import Lab, wait

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable


def quantiles(values: Iterable[float]) -> dict:
    """Return the observed latency percentiles."""
    seq = sorted(values)
    return (
        {
            f"p{p}": round(seq[math.ceil(p * len(seq) / 100) - 1], 3)
            for p in (50, 95, 99)
        }
        if seq
        else {}
    )


def check(expected: Collection[str], rows: list[tuple]) -> None:
    """Check the observed completion count against the submitted work."""
    if (
        len(rows) != len(expected)
        or set(expected) != {r[0] for r in rows}
        or any(r[1] != "SUCCEEDED" or r[2] != 1 for r in rows)
    ):
        msg = "unaccounted run or non-unique outcome"
        raise ValueError(msg)


def record(lab: Lab, name: str, row: dict | list) -> None:
    """Append one measurement to the requested artifact."""
    with (lab.path / name).open("a") as f:
        print(json.dumps(row, default=str), file=f)


def clock(lab: Lab) -> tuple:
    """Estimate the offset between process and database clocks."""
    samples = []
    for _ in range(10):
        start = time.time()
        db = float(lab.one("select extract(epoch from clock_timestamp())"))
        end = time.time()
        samples.append(((end - start) / 2, db - (start + end) / 2))
    return min(samples)


def counters(lab: Lab) -> tuple:
    """Read the database counters used to calculate deltas."""
    row = lab.db.execute("""
        select pg_current_wal_insert_lsn()-'0/0'::pg_lsn,
        (select sum(calls) from pg_stat_user_functions where funcname='claim'),
        (select count(*) from attempts),(select count(*) from attempts where
            state='LOST')
        """).fetchone()
    if row is None:
        msg = "Database counters unavailable"
        raise RuntimeError(msg)
    return row


class _Window(NamedTuple):
    started: float
    counters: tuple
    backlog: int
    probes: list[str]
    postgres: dict


def measure(
    lab: Lab,
    ids: dict[str, float],
    name: str,
    rate: float,
    window: _Window,
) -> dict:
    """Measure the selected workload and record its outcome."""
    then, initial, backlog, probes, postgres = window
    wait(
        lambda: not lab.one("select exists(select from runs where closed_at is null)"),
        600,
        0.15,
    )
    stop = time.monotonic()
    time.sleep(0.5)
    after = counters(lab)
    record(
        lab,
        "pg-series.jsonl",
        {"name": name, "runs": len(ids), "start": postgres, "end": lab.one(SNAPSHOT)},
    )
    uncertainty, offset = clock(lab)
    samples = {
        "sdk_python": [],
        "commit_python": [],
        "sdk_commit": [],
        "queue": [],
        "executor": [],
        "end_to_end": [],
        "timer": [],
    }
    records = []
    keys = list(ids)
    for i in range(0, len(ids), 500):
        batch = keys[i : i + 500]
        rows = lab.db.execute(
            """
                select r.run_id::text,r.status,
                (select count(*) from history where run_id=r.run_id and
                    data->>'event'='WorkflowSucceeded'),
                extract(epoch from pg_xact_commit_timestamp(h.xmin))::float,
                extract(epoch from a.began_at)::float, l.entries->0->>'timestamp',
                extract(epoch from r.closed_at)::float
                from runs r join history h on h.run_id=r.run_id and h.seq=1
                join attempts a on a.run_id=r.run_id and a.step_id='' and
                    a.epoch=1
                left join log_buffers l on l.attempt_id=a.attempt_id where
                    r.run_id=any(%s::uuid[])
                """,
            (batch,),
        ).fetchall()
        check(batch, rows)
        for rid, _status, _events, commit, begin, stamp, finish in rows:
            start = ids[rid] + offset
            records.append([rid, start, commit, begin, stamp, finish])
            samples["sdk_commit"].append(1000 * (commit - start))
            samples["queue"].append(1000 * (begin - commit))
            samples["end_to_end"].append(1000 * (finish - start))
            if stamp:
                entry = datetime.fromisoformat(stamp).timestamp()
                for key, origin in (
                    ("sdk_python", start),
                    ("commit_python", commit),
                    ("executor", begin),
                ):
                    samples[key].append(1000 * (entry - origin))
    if probes:
        timings = lab.db.execute(
            """
                select t.run_id::text,r.status,
                (select count(*) from history where run_id=r.run_id and
                    data->>'event'='WorkflowSucceeded'),
                1000*extract(epoch from pg_xact_commit_timestamp(t.xmin)-t.due_at)
                from timers t join runs r using(run_id) where t.state='FIRED' and
                    t.run_id=any(%s::uuid[])
                """,
            (probes,),
        ).fetchall()
        check(probes, timings)
        samples["timer"] = [float(row[3]) for row in timings]
        record(lab, "timers.jsonl", [name, timings])
    record(lab, "samples.jsonl", [name, records])
    report = {
        "name": name,
        "target": rate,
        "runs": len(ids),
        "throughput": len(ids) / (stop - then),
        "errors": 0,
        "open": 0,
        "missing_logs": len(ids) - len(samples["sdk_python"]),
        "clock_error_ms": uncertainty * 1000,
        "offset_ms": offset * 1000,
        "backlog": backlog,
        "drain_seconds": max(0, stop - then - len(ids) / rate),
        "wal_per_run": float(after[0] - initial[0]) / len(ids),
        "expired": after[3] - initial[3],
        "empty_claims": (after[1] or 0) - (initial[1] or 0) - (after[2] - initial[2]),
        "ms": {k: quantiles(v) for k, v in samples.items()},
    }
    record(lab, "profiles.jsonl", report)
    print(
        name,
        len(ids),
        round(report["throughput"], 2),
        backlog,
        report["ms"]["sdk_python"],
        flush=True,
    )
    return report


async def _upkeep(lab: Lab, then: float) -> None:
    for minute in range(SOAK_MINUTES):
        await asyncio.sleep(max(0, then + minute * 60 - time.monotonic()))
        if minute == ROLLOUT_MINUTE:
            await asyncio.to_thread(lab.up, "b", n=2)
            await asyncio.to_thread(lab.activate, "b", 2)
            record(lab, "rollout.jsonl", {"at": time.time(), "build": "b"})
        if minute == WORKER_LOSS_MINUTE:
            cid = (
                await asyncio.to_thread(lab.compose, "b", "ps", "-q", "worker")
            ).split()[0]
            await asyncio.to_thread(lab.cmd, "docker", "kill", cid)
            record(lab, "faults.jsonl", {"at": time.time(), "lost": cid})
        await asyncio.to_thread(sample, lab, minute)


async def feed(
    lab: Lab,
    name: str,
    rate: float,
    count: int,
    *,
    io: bool = False,
) -> dict:
    """Submit requests at a fixed arrival rate."""
    engine = create_async_engine(
        lab.dsn.replace("postgresql:", "postgresql+psycopg:"),
        pool_size=8,
        max_overflow=8,
    )
    sdk = Client(app, "cloud", "test", engine)
    postgres = lab.one(SNAPSHOT)
    initial = counters(lab)
    ids = {}
    probes = []

    async def probe() -> None:
        result = await sdk.start(timer_probe, "tick")
        probes.append(result.run_id)

    async def send(_i: int) -> None:
        start = time.time()
        result = await sdk.start(release if io else empty, "io" if io else "x" * 1022)
        ids[result.run_id] = start

    then = time.monotonic()
    try:
        async with asyncio.TaskGroup() as group:
            if name == "soak":
                group.create_task(_upkeep(lab, then))
            for i in range(count):
                await asyncio.sleep(max(0, then + i / rate - time.monotonic()))
                group.create_task(send(i))
                if not name.startswith("search-") and i % max(1, round(rate * 5)) == 0:
                    group.create_task(probe())
        if len(ids) != count:
            msg = "Submitted run count differs from the requested load"
            raise RuntimeError(msg)
        backlog = lab.one(
            "select count(*) from commands where state='READY' and due_at<=now()",
        )
    finally:
        await engine.dispose()
    return measure(
        lab,
        ids,
        name,
        rate,
        _Window(then, initial, backlog, probes, postgres),
    )


def profile(lab: Lab, name: str, rate: float, count: int, *, io: bool = False) -> dict:
    """Run a load profile and return its measurements."""
    return asyncio.run(feed(lab, name, rate, count, io=io))


def resources(lab: Lab) -> None:
    """Collect host and container configuration for the report."""
    lab.cmd("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}")
    lab.cmd("docker", "exec", lab.name, "psql", "-U", "postgres", "-c", "show all")
    lab.cmd("docker", "run", "--rm", lab.image, "python", "--version")
    record(
        lab,
        "config.jsonl",
        {
            "pools": lab.env["QUEUECUMBER_POOLS"],
            "host_python": sys.version.split()[0],
            "image": lab.cmd("docker", "image", "inspect", "-f", "{{.Id}}", lab.image),
            "db_version": lab.one("show server_version"),
            "connections": lab.one("select count(*) from pg_stat_activity"),
            "clock": clock(lab),
            "topology": "host SDK, isolated bridge, PostgreSQL 15, one Docker VM",
        },
    )
    print("config", lab.path, flush=True)


def find_rate(lab: Lab, n: int, *, io: bool) -> int:
    """Estimate the sustainable rate for a worker group."""
    rate = 2 if io else 4
    best = 0
    while rate <= MAX_SEARCH_RATE:
        trial = profile(lab, f"search-{n}-{io}-{rate}", rate, rate * 12, io=io)
        if trial["backlog"] > max(2, n) or trial["throughput"] < rate * 0.94:
            break
        best = rate
        rate *= 2
    if not best:
        msg = "no steady rate found"
        raise ValueError(msg)
    return best


def bench(lab: Lab) -> None:
    """Measure throughput at each concurrency level."""
    resources(lab)
    lab.up("a")
    lab.activate("a", 1)
    profile(lab, "warmup", 8, 480)
    for n in (1, 2, 4, 8):
        if n > 1:
            lab.up("a", n=n)
        for io in (False, True):
            rate = find_rate(lab, n, io=io)
            label = f"{n}-" + ("io" if io else "empty")
            profile(lab, label, rate, 10000 if label == "1-empty" else rate * 60, io=io)
            profile(lab, label + "-burst", rate * 2, rate * 120, io=io)


def rss_kib(output: str) -> int:
    """Sum process RSS. BusyBox ps abbreviates large KiB values with m/g."""
    rows = output.splitlines()[1:]
    if not rows:
        msg = "no worker processes"
        raise ValueError(msg)
    total = 0
    for row in rows:
        value = row.split()[1].lower()
        unit = value[-1]
        scale = {"k": 1, "m": 1024, "g": 1024**2}
        total += round(float(value[:-1]) * scale[unit]) if unit in scale else int(value)
    return total


def sample(lab: Lab, minute: int = 0) -> None:
    """Capture one resource sample for the report."""
    containers = lab.compose(
        "b" if lab.one("select build from deployments") == "b" else "a",
        "ps",
        "-q",
        "worker",
    ).split()
    if not containers:
        return
    stats = lab.cmd(
        "docker",
        "stats",
        "--no-stream",
        "--format",
        "{{json .}}",
        *containers,
    ).splitlines()
    workers = [json.loads(line) for line in stats]
    for worker in workers:
        output = lab.cmd("docker", "top", worker["Container"], "-eo", "pid,rss,comm")
        worker["rss_kib"] = rss_kib(output)
    record(
        lab,
        "resources.jsonl",
        {
            "at": time.time(),
            "minute": minute,
            "postgres": lab.one(SNAPSHOT),
            "workers": workers,
            "connections": lab.one("select count(*) from pg_stat_activity"),
            "queue": lab.one("select count(*) from commands where state='READY'"),
        },
    )


def soak(lab: Lab) -> None:
    """Measure sustained load and recovery after worker loss."""
    resources(lab)
    lab.up("a")
    lab.activate("a", 1)
    rate = find_rate(lab, 1, io=True) * 0.7
    then = time.monotonic()
    profile(lab, "soak", rate, math.ceil(rate * SOAK_SECONDS) + 1, io=True)
    if not (time.monotonic() - then >= SOAK_SECONDS):
        msg = "Soak ended before the required duration"
        raise RuntimeError(msg)


if __name__ == "__main__":
    with Lab() as lab:
        if sys.argv[1] == "smoke":
            resources(lab)
            lab.up("a")
            lab.activate("a", 1)
            profile(lab, "smoke", 8, 60)
            sample(lab)
        elif sys.argv[1] == "bench":
            bench(lab)
        elif sys.argv[1] == "soak":
            soak(lab)
        else:
            raise ValueError(sys.argv[1])
