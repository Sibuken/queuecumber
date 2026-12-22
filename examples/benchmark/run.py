# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure the same operation through four FastAPI routes.

Latency phase: `repeats` whole runs of `count` requests per route, route order
rotated after every batch and offset per repeat. Samples carry their repeat
index; benchmark.json holds per-repeat and aggregate summaries.

Sustained phase: each route is driven alone at the configured concurrency for
`sustained_seconds`; only completions inside the window count, in-flight
requests at the deadline are cancelled and reported as discarded. This is the
throughput number. The batch-elapsed figure in stats.summarize is kept only
as a derived check (at concurrency 1 it is exactly 1/latency).
"""

import asyncio
import json
import os
import platform
import statistics
import subprocess
import time
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

import psycopg

from examples.benchmark.memory import (
    monitor_engine,
    summarize_memory,
)
from examples.benchmark.stats import summarize
from examples.settings import BenchmarkSettings
from queuecumber.settings import JournalSettings

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

ENGINES = ["prefect_warm", "prefect", "queuecumber", "temporal"]
_LOADAVG_LIMIT = 0.35
_FSYNC_LIMIT_MS = 20.0
_IO_PRESSURE_LIMIT = 5.0
_WARMUP_COUNT = 2
_CANARY_PROBES = 20
_MIN_MOUNTINFO_FIELDS = 5


def clock() -> tuple[int, int, str]:
    """Estimate the offset between process and database clocks."""
    # The worker shares the Docker host's clock with PostgreSQL.
    with psycopg.connect(JournalSettings().dsn.get_secret_value()) as db:
        probes = []
        for _ in range(10):
            start = time.time_ns()
            row = db.execute("select extract(epoch from clock_timestamp())").fetchone()
            end = time.time_ns()
            if not row:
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


def host_info() -> dict[str, object]:
    """Collect lightweight host metadata for run provenance."""
    try:
        load = list(os.getloadavg())
    except OSError:
        load = []
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "loadavg": load,
    }


def _mount_fstype(target: Path) -> str | None:
    resolved = target.resolve()
    try:
        lines = Path("/proc/self/mountinfo").read_text().splitlines()
    except OSError:
        return None
    best_len = -1
    best_type: str | None = None
    for line in lines:
        head, sep, tail = line.partition(" - ")
        if not sep:
            continue
        fields = head.split()
        tail_fields = tail.split()
        if len(fields) < _MIN_MOUNTINFO_FIELDS or not tail_fields:
            continue
        mount_point = fields[4].replace("\\040", " ")
        try:
            resolved.relative_to(Path(mount_point))
        except ValueError:
            continue
        if len(mount_point) > best_len:
            best_len = len(mount_point)
            best_type = tail_fields[0]
    return best_type


def fsync_canary(folder: Path, canary_dir: str | None) -> float | None:
    """Measure median 4 KiB fsync latency on the journal backing filesystem."""
    probe_dir = Path(canary_dir) if canary_dir else folder
    # The volume may live inside Docker's VM or under a restricted host path.
    if not probe_dir.is_dir():
        return None
    # Walk up to the nearest writable ancestor on the same mount.
    while not os.access(probe_dir, os.W_OK):
        parent = probe_dir.parent
        if parent == probe_dir or parent.stat().st_dev != probe_dir.stat().st_dev:
            break
        probe_dir = parent
    if _mount_fstype(probe_dir) == "tmpfs":
        msg = (
            f"fsync canary probe dir {probe_dir} is on tmpfs; point "
            "BENCH_CANARY_DIR at the journal volume source"
        )
        raise RuntimeError(msg)
    probe = probe_dir / ".fsync-probe.bin"
    latencies: list[float] = []
    try:
        with probe.open("wb") as stream:
            for _ in range(_CANARY_PROBES):
                stream.write(b"x" * 4096)
                stream.flush()
                begin = time.perf_counter()
                os.fsync(stream.fileno())
                latencies.append((time.perf_counter() - begin) * 1000)
    finally:
        probe.unlink(missing_ok=True)
    return round(statistics.median(latencies), 3)


def pressure_io_avg60() -> float | None:
    """Read 60-second I/O PSI average when available on Linux."""
    try:
        first = Path("/proc/pressure/io").read_text().splitlines()[0]
    except OSError, IndexError:
        return None
    for token in first.split():
        if token.startswith("avg60="):
            return float(token.removeprefix("avg60="))
    return None


def load_guard(folder: Path, settings: BenchmarkSettings) -> dict[str, object]:
    """Refuse contaminated runs unless BENCH_ALLOW_LOADED=1 is set."""
    info = host_info()
    loadavg = info["loadavg"]
    cpu_count = info["cpu_count"]
    ratio = (
        loadavg[0] / cpu_count
        if isinstance(loadavg, list)
        and loadavg
        and isinstance(cpu_count, int)
        and cpu_count > 0
        else None
    )
    canary = fsync_canary(folder, settings.canary_dir)
    if canary is None and not settings.allow_loaded:
        msg = (
            "Journal volume unavailable for fsync checks. Check host permissions "
            "and whether the volume is accessible outside the Docker VM. "
            "Use --allow-loaded for a smoke run."
        )
        raise RuntimeError(msg)
    pressure = pressure_io_avg60()
    checks: dict[str, object] = {
        "loadavg1_per_cpu": round(ratio, 4) if ratio is not None else None,
        "fsync_canary_ms": canary,
        "pressure_io_avg60": pressure,
    }
    violated = [
        name
        for name, bad in (
            (
                f"loadavg1_per_cpu>{_LOADAVG_LIMIT}",
                ratio is not None and ratio > _LOADAVG_LIMIT,
            ),
            (
                f"fsync_canary_ms>{_FSYNC_LIMIT_MS:g}",
                canary is not None and canary > _FSYNC_LIMIT_MS,
            ),
            (
                f"pressure_io_avg60>{_IO_PRESSURE_LIMIT:g}",
                pressure is not None and pressure > _IO_PRESSURE_LIMIT,
            ),
        )
        if bad
    ]
    if violated and not settings.allow_loaded:
        msg = (
            f"Host looks contaminated ({', '.join(violated)}; checks={checks}); "
            "rerun on an idle host or pass --allow-loaded"
        )
        raise RuntimeError(msg)
    return checks


def _build_config(
    settings: BenchmarkSettings,
    engines: list[str],
    guard: dict[str, object],
    clock_info: tuple[int, int, str],
    params: dict[str, object],
) -> dict[str, object]:
    uncertainty, offset, pg = clock_info
    commit, dirty = revision()
    versions = {
        p: version(p)
        for p in ("fastapi", "prefect", "queuecumber", "sqlalchemy", "uvicorn")
    }
    try:
        versions["temporalio"] = version("temporalio")
    except PackageNotFoundError:
        versions["temporalio"] = "absent"
    pools = json.loads(os.environ.get("QUEUECUMBER_POOLS", "{}"))
    return {
        **params,
        "warmup": _WARMUP_COUNT,
        "engines": engines,
        "prefect_pool": "process",
        "worker_pid": settings.worker_pid,
        "temporal_worker_pid": settings.temporal_worker_pid,
        "worker_query_seconds": settings.query_seconds,
        "prefect_limit": settings.prefect_limit,
        "queuecumber_pools": pools,
        "temporal_max_activities": settings.temporal_max_activities,
        "result_poll_ms": {"prefect": 50},
        "python": platform.python_version(),
        "postgres": pg,
        "versions": versions,
        "commit": commit,
        "dirty": dirty,
        "docker_offset_ns": offset,
        "clock_error_ns": uncertainty,
        "host_start": host_info(),
        "host_guard_start": guard,
        "fsync_canary_ms_start": guard["fsync_canary_ms"],
    }


def _render_report(
    result: dict[str, dict],
    sustained: dict[str, dict],
    memory: dict[str, dict[str, object]],
    config: dict[str, object],
    uncertainty_ns: int,
) -> str:
    lines = [
        "# FastAPI shipment comparison",
        "",
        (
            f"{config['count']} requests per route x {config['repeats']} repeats, "
            f"concurrency {config['concurrency']}, simulated I/O "
            f"{config['delay_ms']} ms, sustained "
            f"{config['sustained_seconds']} s/route. Two warmups excluded. Batch "
            "req/s is completions over active batch seconds only; sustained req/s "
            "counts completions inside the window."
        ),
        "",
        "Milliseconds, p50 / p95 / p99.",
        "",
        (
            "| Route | To start | Work | To finish | HTTP | Batch req/s | "
            "Sustained req/s | Peak RAM (MiB) |"
        ),
        "|---|---|---|---|---|---|---|---|",
    ]
    api_mib = max(
        (
            float(val)
            for mem in memory.values()
            if isinstance(val := mem.get("api_peak_mib"), float | int)
        ),
        default=None,
    )
    api_memory = f"~{api_mib:.1f} MiB" if api_mib is not None else "unavailable"
    modes = config.get("queuecumber_wait_modes")
    observed = ", ".join(modes) if isinstance(modes, list) and modes else "unavailable"
    for engine, stats in result.items():
        cells = [
            " / ".join(map(str, stats[key].values()))
            for key in ("start_ms", "work_ms", "finish_ms", "http_ms")
        ]
        cells.append(str(stats["throughput"]))
        cells.append(str(sustained.get(engine, {}).get("requests_per_second", "-")))
        peak = memory.get(engine, {}).get("engine_peak_mib")
        cells.append(str(peak) if peak is not None else "unavailable")
        lines.append(f"| {engine} | " + " | ".join(cells) + " |")
    lines += [
        "",
        (
            "prefect_warm runs the Prefect flow/task in the API process "
            "(engine overhead without subprocess cold start). prefect uses a "
            "deployment, a Process worker and a local server. Queuecumber uses "
            "a separate pre-warmed worker. "
            f"Observed Queuecumber result waits: {observed}. "
            "temporal uses a PostgreSQL-backed Temporal "
            "server and a separate worker process."
        ),
        (
            f"Peak RAM excludes the shared FastAPI process ({api_memory}); "
            "full per-component breakdown is in benchmark.json."
        ),
        (
            f"Docker clock uncertainty estimate ±{uncertainty_ns / 1e6:.3f} ms. "
            "See benchmark.json for versions."
        ),
    ]
    if not config["sustained_seconds"]:
        lines.append("Peak memory was unavailable because sustained load was disabled.")
    if (
        config.get("fsync_canary_ms_start") is None
        or config.get("fsync_canary_ms_end") is None
    ):
        lines.append("Journal fsync checks were incomplete. Treat this as a smoke run.")
    return "\n".join(lines) + "\n"


async def _run_latency(
    request: Callable[[str, int], Awaitable[dict]],
    engines: list[str],
    folder: Path,
    params: tuple[int, int, int],
) -> tuple[dict[str, list[dict]], dict[str, float], list[dict[str, float]]]:
    count, concurrency, repeats = params
    rows: dict[str, list[dict]] = {engine: [] for engine in engines}
    elapsed = dict.fromkeys(engines, 0.0)
    elapsed_run: list[dict[str, float]] = [
        dict.fromkeys(engines, 0.0) for _ in range(repeats)
    ]
    with (folder / "samples.jsonl").open("w") as stream:
        for run_idx in range(repeats):
            shift = run_idx % len(engines)
            order = engines[shift:] + engines[:shift]
            for i in range(0, count, concurrency):
                for engine in order:
                    begin = time.perf_counter()
                    batch = await asyncio.gather(
                        *(
                            request(engine, run_idx)
                            for _ in range(min(concurrency, count - i))
                        ),
                    )
                    batch_seconds = time.perf_counter() - begin
                    elapsed[engine] += batch_seconds
                    elapsed_run[run_idx][engine] += batch_seconds
                    rows[engine].extend(batch)
                    for sample in batch:
                        print(json.dumps(sample), file=stream, flush=True)
                order = order[1:] + order[:1]
    return rows, elapsed, elapsed_run


async def _run_sustained_one(
    request: Callable[[str, int], Awaitable[dict]],
    engine: str,
    *,
    concurrency: int,
    seconds: float,
    run_idx: int,
) -> dict:
    completed: list[tuple[float, dict]] = []

    async def drive() -> None:
        while True:
            sample = await request(engine, run_idx)
            completed.append((time.monotonic(), sample))

    deadline = time.monotonic() + seconds
    tasks = [asyncio.create_task(drive()) for _ in range(concurrency)]
    await asyncio.sleep(seconds)
    for task in tasks:
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for outcome in results:
        if isinstance(outcome, Exception):
            raise outcome
    discarded = sum(1 for r in results if isinstance(r, asyncio.CancelledError))
    in_window = [s for ended, s in completed if ended <= deadline]
    return {
        "seconds": seconds,
        "completed": len(in_window),
        "discarded_inflight": discarded,
        "requests_per_second": round(len(in_window) / seconds, 3),
    }


def _select_engines() -> list[str]:
    engines = [
        e.strip()
        for e in os.environ.get("BENCH_ENGINES", ",".join(ENGINES)).split(",")
        if e.strip()
    ]
    unknown = set(engines) - set(ENGINES)
    if unknown or not engines:
        msg = f"Unknown BENCH_ENGINES: {sorted(unknown)}"
        raise ValueError(msg)
    return engines


async def measure(  # noqa: PLR0913, PLR0917 - Explicit CLI parameters.
    url: str,
    folder: Path,
    count: int,
    concurrency: int,
    delay_ms: int,
    repeats: int = 1,
    sustained_seconds: float = 0.0,
) -> None:
    """Collect latency and optional sustained-load measurements."""
    import httpx  # noqa: PLC0415 - Optional benchmark dependency.

    settings = BenchmarkSettings()
    engines = _select_engines()
    guard = load_guard(folder, settings)
    clock_info = clock()
    uncertainty, offset, _ = clock_info
    config = _build_config(
        settings,
        engines,
        guard,
        clock_info,
        {
            "count": count,
            "concurrency": concurrency,
            "delay_ms": delay_ms,
            "repeats": repeats,
            "sustained_seconds": sustained_seconds,
        },
    )
    summary = folder / "benchmark.json"
    summary.write_text(json.dumps({"config": config, "status": "incomplete"}, indent=2))
    containers: dict[str, str] = json.loads(os.environ.get("BENCH_CONTAINERS", "{}"))
    pids: dict[str, int | None] = {
        "api": int(os.environ["BENCH_API_PID"])
        if os.environ.get("BENCH_API_PID")
        else None,
        "prefect_server": int(os.environ["BENCH_PREFECT_SERVER_PID"])
        if os.environ.get("BENCH_PREFECT_SERVER_PID")
        else None,
        "prefect_worker": settings.worker_pid,
        "temporal_worker": settings.temporal_worker_pid,
    }
    sustained: dict[str, dict] = {}
    memory: dict[str, dict[str, object]] = {}
    async with httpx.AsyncClient(
        base_url=url,
        timeout=90,
        trust_env=False,
        limits=httpx.Limits(max_connections=max(concurrency, len(engines))),
    ) as http:
        wait_modes: set[str] = set()

        async def request(engine: str, run_idx: int = -1) -> dict:
            key = uuid4().hex
            payload = {"order_id": key, "delay_ms": delay_ms}
            started = time.time_ns()
            begin = time.perf_counter_ns()
            response = await http.post("/run/" + engine, json=payload)
            duration = (time.perf_counter_ns() - begin) / 1e6
            receipt = response.raise_for_status().json()
            if engine == "queuecumber" and run_idx >= 0:
                wait_modes.update(
                    response.headers.get_list("X-Queuecumber-Wait", split_commas=True)
                    or ["unavailable"],
                )
            if receipt["label"] != "GROUND / " + key.upper():
                msg = f"Incorrect result for {key}"
                raise ValueError(msg)
            origin = started + (offset if engine == "queuecumber" else 0)
            return {
                "engine": engine,
                "run": run_idx,
                "order_id": key,
                "pid": receipt["pid"],
                "start_ms": (receipt["started_ns"] - origin) / 1e6,
                "work_ms": (receipt["finished_ns"] - receipt["started_ns"]) / 1e6,
                "finish_ms": (receipt["finished_ns"] - origin) / 1e6,
                "http_ms": duration,
            }

        for engine in engines:
            for _ in range(_WARMUP_COUNT):
                await request(engine)
        rows, elapsed, elapsed_run = await _run_latency(
            request,
            engines,
            folder,
            (count, concurrency, repeats),
        )
        if sustained_seconds > 0:
            for engine in engines:
                async with monitor_engine(
                    engine,
                    containers=containers,
                    pids=pids,
                ) as mem_samples:
                    sustained[engine] = await _run_sustained_one(
                        request,
                        engine,
                        concurrency=concurrency,
                        seconds=sustained_seconds,
                        run_idx=repeats,
                    )
                memory[engine] = summarize_memory(mem_samples)
                print(
                    json.dumps(
                        {
                            "engine": engine,
                            "sustained": sustained[engine],
                            "memory": memory[engine],
                        },
                    ),
                    flush=True,
                )
                if engine != engines[-1]:
                    await asyncio.sleep(2)
        else:
            for engine in engines:
                memory[engine] = {
                    **summarize_memory([]),
                    "reason": "Sustained load disabled",
                }

    config["queuecumber_wait_modes"] = sorted(wait_modes)
    config["host_end"] = host_info()
    config["fsync_canary_ms_end"] = fsync_canary(folder, settings.canary_dir)
    result = {k: summarize(samples, elapsed[k]) for k, samples in rows.items()}
    runs = [
        {
            "run": r,
            "results": {
                k: summarize([s for s in v if s["run"] == r], elapsed_run[r][k])
                for k, v in rows.items()
            },
        }
        for r in range(repeats)
    ]
    summary.write_text(
        json.dumps(
            {
                "config": config,
                "status": "complete",
                "results": result,
                "runs": runs,
                "sustained": sustained,
                "memory": memory,
            },
            indent=2,
        ),
    )
    report = _render_report(result, sustained, memory, config, uncertainty)
    (folder / "comparison.md").write_text(report)
    print(report)
