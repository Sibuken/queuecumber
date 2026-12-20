# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure the same operation through three FastAPI routes."""

import asyncio
import json
import platform
import subprocess
import time
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg

from examples.benchmark.stats import summarize
from examples.settings import BenchmarkSettings
from queuecumber.settings import JournalSettings


def clock() -> tuple[int, int, str]:
    # The worker shares the Docker host's clock with PostgreSQL.
    """Estimate the offset between process and database clocks."""
    with psycopg.connect(JournalSettings().dsn.get_secret_value()) as db:
        probes = []
        for _ in range(10):
            start = time.time_ns()
            row = db.execute("select extract(epoch from clock_timestamp())").fetchone()
            end = time.time_ns()
            if not (row):
                msg = "Missing database timestamp"
                raise RuntimeError(msg)
            probes.append(
                ((end - start) // 2, int(row[0] * 10**9) - (start + end) // 2),
            )
        return (*min(probes), db.info.parameter_status("server_version") or "unknown")


def revision() -> tuple[str | None, bool | None]:
    """Source archives may lack both a Git checkout and the Git executable."""
    if not Path(".git").exists():
        return None, None
    try:
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True)
        status = subprocess.check_output(["git", "status", "--short"])
    except FileNotFoundError, subprocess.CalledProcessError:
        return None, None
    return commit.strip(), bool(status)


async def measure(
    url: str,
    folder: Path,
    count: int,
    concurrency: int,
    delay_ms: int,
) -> None:
    """Collect measurements for the selected workload."""
    engines = ["direct", "prefect", "queuecumber"]
    uncertainty, offset, pg = clock()
    commit, dirty = revision()
    settings = BenchmarkSettings()
    config = {
        "count": count,
        "concurrency": concurrency,
        "delay_ms": delay_ms,
        "warmup": 2,
        "prefect_pool": "process",
        "worker_pid": settings.worker_pid,
        "worker_query_seconds": settings.query_seconds,
        "prefect_limit": 2,
        "result_poll_ms": 50,
        "python": platform.python_version(),
        "postgres": pg,
        "versions": {
            p: version(p)
            for p in ("fastapi", "prefect", "queuecumber", "sqlalchemy", "uvicorn")
        },
        "commit": commit,
        "dirty": dirty,
        "docker_offset_ns": offset,
        "clock_error_ns": uncertainty,
    }
    rows: dict[str, list[dict]] = {engine: [] for engine in engines}
    elapsed = dict.fromkeys(engines, 0.0)

    async def request(engine: str) -> dict:
        key = uuid4().hex
        payload = {"order_id": key, "delay_ms": delay_ms}
        started = time.time_ns()
        begin = time.perf_counter_ns()
        response = await http.post("/run/" + engine, json=payload)
        duration = (time.perf_counter_ns() - begin) / 1e6
        receipt = response.raise_for_status().json()
        if receipt["label"] != "GROUND / " + key.upper():
            msg = f"Incorrect result for {key}"
            raise ValueError(msg)
        origin = started + (offset if engine == "queuecumber" else 0)
        return {
            "engine": engine,
            "order_id": key,
            "pid": receipt["pid"],
            "start_ms": (receipt["started_ns"] - origin) / 1e6,
            "work_ms": (receipt["finished_ns"] - receipt["started_ns"]) / 1e6,
            "finish_ms": (receipt["finished_ns"] - origin) / 1e6,
            "http_ms": duration,
        }

    summary = folder / "benchmark.json"
    summary.write_text(json.dumps({"config": config, "status": "incomplete"}, indent=2))
    async with httpx.AsyncClient(
        base_url=url,
        timeout=90,
        trust_env=False,
        limits=httpx.Limits(max_connections=concurrency),
    ) as http:
        for engine in engines:
            for _ in range(config["warmup"]):
                await request(engine)
        with (folder / "samples.jsonl").open("w") as stream:
            for i in range(0, count, concurrency):
                for engine in engines:
                    begin = time.perf_counter()
                    batch = await asyncio.gather(
                        *(request(engine) for _ in range(min(concurrency, count - i))),
                    )
                    elapsed[engine] += time.perf_counter() - begin
                    rows[engine].extend(batch)
                    for sample in batch:
                        print(json.dumps(sample), file=stream, flush=True)
                engines = engines[1:] + engines[:1]
    result = {k: summarize(samples, elapsed[k]) for k, samples in rows.items()}
    summary.write_text(
        json.dumps(
            {"config": config, "status": "complete", "results": result},
            indent=2,
        ),
    )
    lines = [
        "# FastAPI shipment comparison",
        "",
        (
            f"{count} requests per route, concurrency {concurrency}, "
            f"simulated I/O {delay_ms} ms. Two warmups excluded."
        ),
        "",
        (
            "Milliseconds, p50 / p95 / p99. Throughput uses only each route's "
            "active batches."
        ),
        "",
        "| Route | To start | Work | To finish | HTTP | Requests/s |",
        "|---|---|---|---|---|---|",
    ]
    for engine, stats in result.items():
        cells = [
            " / ".join(map(str, stats[key].values()))
            for key in ("start_ms", "work_ms", "finish_ms", "http_ms")
        ]
        lines.append(
            f"| {engine} | " + " | ".join(cells) + f" | {stats['throughput']} |",
        )
    lines += [
        "",
        (
            "Direct runs in FastAPI. Prefect uses a deployment, a Process worker "
            "and a local server. Queuecumber uses a separate worker and result "
            "polling."
        ),
        (
            f"Docker clock uncertainty estimate ±{uncertainty / 1e6:.3f} ms. "
            "See benchmark.json for versions."
        ),
    ]
    report = "\n".join(lines) + "\n"
    (folder / "comparison.md").write_text(report)
    print(report)
