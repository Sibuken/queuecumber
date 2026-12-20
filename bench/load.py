"""Open-loop SDK generator for the release lab (AC-706)."""

import asyncio
import json
import math
import sys
import time
from datetime import datetime

from sqlalchemy.ext.asyncio import create_async_engine

from examples.lab.release import app, empty, release, timer_probe
from queuecumber.client import Client
from tests.release.lab import Lab, wait


def quantiles(values):
    seq = sorted(values)
    return (
        {
            f"p{p}": round(seq[math.ceil(p * len(seq) / 100) - 1], 3)
            for p in (50, 95, 99)
        }
        if seq
        else {}
    )


def check(expected, rows):
    if (
        len(rows) != len(expected)
        or set(expected) != {r[0] for r in rows}
        or any(r[1] != "SUCCEEDED" or r[2] != 1 for r in rows)
    ):
        raise ValueError("unaccounted run or non-unique outcome")


def record(lab, name, row):
    with (lab.path / name).open("a") as f:
        print(json.dumps(row, default=str), file=f)


def clock(lab):
    samples = []
    for _ in range(10):
        start = time.time()
        db = float(lab.one("select extract(epoch from clock_timestamp())"))
        end = time.time()
        samples.append(((end - start) / 2, db - (start + end) / 2))
    return min(samples)


def counters(lab):
    return lab.db.execute("""select pg_current_wal_insert_lsn()-'0/0'::pg_lsn,
    (select sum(calls) from pg_stat_user_functions where funcname='claim'),
    (select count(*) from attempts),(select count(*) from attempts where state='LOST')""").fetchone()


def measure(lab, ids, name, rate, then, initial, backlog, probes):
    wait(
        lambda: not lab.one("select exists(select from runs where closed_at is null)"),
        600,
        0.15,
    )
    stop = time.monotonic()
    time.sleep(0.5)
    after = counters(lab)
    uncertainty, offset = clock(lab)
    samples = dict(
        sdk_python=[],
        commit_python=[],
        sdk_commit=[],
        queue=[],
        executor=[],
        end_to_end=[],
        timer=[],
    )
    records = []
    keys = list(ids)
    for i in range(0, len(ids), 500):
        batch = keys[i : i + 500]
        rows = lab.db.execute(
            """select r.run_id::text,r.status,
          (select count(*) from history where run_id=r.run_id and data->>'event'='WorkflowSucceeded'),
          extract(epoch from pg_xact_commit_timestamp(h.xmin))::float,
          extract(epoch from a.began_at)::float, l.entries->0->>'timestamp',
          extract(epoch from r.closed_at)::float
          from runs r join history h on h.run_id=r.run_id and h.seq=1
          join attempts a on a.run_id=r.run_id and a.step_id='' and a.epoch=1
          left join log_buffers l on l.attempt_id=a.attempt_id where r.run_id=any(%s::uuid[])""",
            (batch,),
        ).fetchall()
        check(batch, rows)
        for rid, status, events, commit, begin, stamp, finish in rows:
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
            """select t.run_id::text,r.status,
          (select count(*) from history where run_id=r.run_id and data->>'event'='WorkflowSucceeded'),
          1000*extract(epoch from pg_xact_commit_timestamp(t.xmin)-t.due_at)
          from timers t join runs r using(run_id) where t.state='FIRED' and t.run_id=any(%s::uuid[])""",
            (probes,),
        ).fetchall()
        check(probes, timings)
        samples["timer"] = [float(row[3]) for row in timings]
        record(lab, "timers.jsonl", [name, timings])
    record(lab, "samples.jsonl", [name, records])
    report = dict(
        name=name,
        target=rate,
        runs=len(ids),
        throughput=len(ids) / (stop - then),
        errors=0,
        open=0,
        missing_logs=len(ids) - len(samples["sdk_python"]),
        clock_error_ms=uncertainty * 1000,
        offset_ms=offset * 1000,
        backlog=backlog,
        drain_seconds=max(0, stop - then - len(ids) / rate),
        wal_per_run=float(after[0] - initial[0]) / len(ids),
        expired=after[3] - initial[3],
        empty_claims=(after[1] or 0) - (initial[1] or 0) - (after[2] - initial[2]),
        ms={k: quantiles(v) for k, v in samples.items()},
    )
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


async def feed(lab, name, rate, count, io=False):
    engine = create_async_engine(
        lab.dsn.replace("postgresql:", "postgresql+psycopg:"),
        pool_size=8,
        max_overflow=8,
    )
    sdk = Client(app, "cloud", "test", engine)
    initial = counters(lab)
    ids = {}
    probes = []

    async def probe():
        result = await sdk.start(timer_probe, "tick")
        probes.append(result.run_id)

    async def upkeep():
        for minute in range(360):
            await asyncio.sleep(max(0, then + minute * 60 - time.monotonic()))
            if minute == 90:
                await asyncio.to_thread(lab.up, "b", False, 2)
                await asyncio.to_thread(lab.activate, "b", 2)
                record(lab, "rollout.jsonl", dict(at=time.time(), build="b"))
            if minute == 180:
                cid = (
                    await asyncio.to_thread(lab.compose, "b", "ps", "-q", "worker")
                ).split()[0]
                await asyncio.to_thread(lab.cmd, "docker", "kill", cid)
                record(lab, "faults.jsonl", dict(at=time.time(), lost=cid))
            await asyncio.to_thread(sample, lab, minute)

    async def send(i):
        start = time.time()
        result = await sdk.start(release if io else empty, "io" if io else "x" * 1022)
        ids[result.run_id] = start

    then = time.monotonic()
    try:
        async with asyncio.TaskGroup() as group:
            if name == "soak":
                group.create_task(upkeep())
            for i in range(count):
                await asyncio.sleep(max(0, then + i / rate - time.monotonic()))
                group.create_task(send(i))
                if not name.startswith("search-") and i % max(1, round(rate * 5)) == 0:
                    group.create_task(probe())
        assert len(ids) == count
        backlog = lab.one(
            "select count(*) from commands where state='READY' and due_at<=now()"
        )
    finally:
        await engine.dispose()
    return measure(lab, ids, name, rate, then, initial, backlog, probes)


def profile(*args):
    return asyncio.run(feed(*args))


def resources(lab):
    lab.cmd("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}")
    lab.cmd("docker", "exec", lab.name, "psql", "-U", "postgres", "-c", "show all")
    lab.cmd("docker", "run", "--rm", lab.image, "python", "--version")
    record(
        lab,
        "config.jsonl",
        dict(
            pools=lab.env["QUEUECUMBER_POOLS"],
            host_python=sys.version.split()[0],
            image=lab.cmd("docker", "image", "inspect", "-f", "{{.Id}}", lab.image),
            db_version=lab.one("show server_version"),
            connections=lab.one("select count(*) from pg_stat_activity"),
            clock=clock(lab),
            topology="host SDK, isolated bridge, PostgreSQL 15, one Docker VM",
        ),
    )
    print("config", lab.path, flush=True)


def find_rate(lab, n, io):
    rate = 2 if io else 4
    best = 0
    while rate <= 256:
        trial = profile(lab, f"search-{n}-{io}-{rate}", rate, rate * 12, io)
        if trial["backlog"] > max(2, n) or trial["throughput"] < rate * 0.94:
            break
        best = rate
        rate *= 2
    if not best:
        raise ValueError("no steady rate found")
    return best


def bench(lab):
    resources(lab)
    lab.up("a")
    lab.activate("a", 1)
    profile(lab, "warmup", 8, 480)
    for n in (1, 2, 4, 8):
        if n > 1:
            lab.up("a", n=n)
        for io in (False, True):
            rate = find_rate(lab, n, io)
            label = f"{n}-" + ("io" if io else "empty")
            profile(lab, label, rate, 10000 if label == "1-empty" else rate * 60, io)
            profile(lab, label + "-burst", rate * 2, rate * 120, io)


def rss_kib(output: str) -> int:
    """Sum process RSS. BusyBox ps abbreviates large KiB values with m/g."""
    rows = output.splitlines()[1:]
    if not rows:
        raise ValueError("no worker processes")
    total = 0
    for row in rows:
        value = row.split()[1].lower()
        unit = value[-1]
        scale = {"k": 1, "m": 1024, "g": 1024**2}
        total += round(float(value[:-1]) * scale[unit]) if unit in scale else int(value)
    return total


def sample(lab, minute: int = 0):
    containers = lab.compose(
        "b" if lab.one("select build from deployments") == "b" else "a",
        "ps",
        "-q",
        "worker",
    ).split()
    if not containers:
        return
    stats = lab.cmd(
        "docker", "stats", "--no-stream", "--format", "{{json .}}", *containers
    ).splitlines()
    workers = [json.loads(line) for line in stats]
    for worker in workers:
        output = lab.cmd("docker", "top", worker["Container"], "-eo", "pid,rss,comm")
        worker["rss_kib"] = rss_kib(output)
    record(
        lab,
        "resources.jsonl",
        dict(
            at=time.time(),
            minute=minute,
            workers=workers,
            connections=lab.one("select count(*) from pg_stat_activity"),
            queue=lab.one("select count(*) from commands where state='READY'"),
        ),
    )


def soak(lab):
    resources(lab)
    lab.up("a")
    lab.activate("a", 1)
    rate = find_rate(lab, 1, True) * 0.7
    then = time.monotonic()
    profile(lab, "soak", rate, math.ceil(rate * 21600) + 1, True)
    assert time.monotonic() - then >= 21600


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
