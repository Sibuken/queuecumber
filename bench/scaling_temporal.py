# SPDX-FileCopyrightText: Queuecumber contributors

"""Temporal worker and benchmark driver for cross-engine CPU scaling.

Run under an environment with ``temporalio`` installed (for example via
``uv run --no-project --with temporalio==1.38.0 --python .venv/bin/python``).
"""

import argparse
import asyncio
import json
import math
import multiprocessing
import os
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.worker import SharedStateManager, Worker

from examples.lab.scaling import CpuJob, run_cpu_job


def _execute_cpu(payload: dict[str, Any]) -> dict[str, Any]:
    job = CpuJob(
        lengths=list(payload["lengths"]),
        capacity=int(payload["capacity"]),
        repeats=int(payload["repeats"]),
    )
    return asdict(run_cpu_job(job))


@activity.defn(name="cpu_fit_async")
async def cpu_fit_async(payload: dict[str, Any]) -> dict[str, Any]:
    """Run pure-Python CPU work directly on the single-process event loop."""
    return _execute_cpu(payload)


@activity.defn(name="cpu_fit_sync")
def cpu_fit_sync(payload: dict[str, Any]) -> dict[str, Any]:
    """Run pure-Python CPU work inside a ProcessPoolExecutor subprocess."""
    return _execute_cpu(payload)


@workflow.defn(name="CpuScaleAsync")
class CpuScaleAsync:
    """Workflow dispatching to the single-process async Python activity."""

    @workflow.run
    async def run(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute one CPU activity on the worker event loop."""
        return await workflow.execute_activity(
            cpu_fit_async,
            payload,
            start_to_close_timeout=timedelta(seconds=60),
        )


@workflow.defn(name="CpuScaleProcess")
class CpuScaleProcess:
    """Workflow dispatching to the ProcessPoolExecutor-backed activity."""

    @workflow.run
    async def run(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Execute one CPU activity in a dedicated worker process."""
        return await workflow.execute_activity(
            cpu_fit_sync,
            payload,
            start_to_close_timeout=timedelta(seconds=60),
        )


def _quantiles(values: list[float]) -> dict[str, float]:
    seq = sorted(values)
    if not seq:
        return {}
    out = {
        f"p{p}": round(seq[math.ceil(p * len(seq) / 100) - 1], 3) for p in (50, 95, 99)
    }
    out["min"] = round(seq[0], 3)
    out["max"] = round(seq[-1], 3)
    out["mean"] = round(sum(seq) / len(seq), 3)
    return out


def _read_rss_swap_kib(pids: set[int]) -> dict[str, int | None]:
    rss = 0
    swap = 0
    for pid in pids:
        status_path = Path(f"/proc/{pid}/status")
        try:
            status = status_path.read_text()
        except OSError:
            return dict.fromkeys(("rss_kib", "swap_kib", "total_kib"))
        if "VmRSS:" not in status or "VmSwap:" not in status:
            return dict.fromkeys(("rss_kib", "swap_kib", "total_kib"))
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                rss += int(line.split()[1])
            elif line.startswith("VmSwap:"):
                swap += int(line.split()[1])
    return {"rss_kib": rss, "swap_kib": swap, "total_kib": rss + swap}


@dataclass(frozen=True)
class RunSpec:
    """Parameters for one Temporal worker scaling measurement."""

    mode: str
    cores: int
    count: int
    concurrency: int
    job: dict[str, Any]
    expected_cuts: list[int]
    expected_total: int
    warmup: int


def _build_result(
    spec: RunSpec,
    wall_s: float,
    latencies: list[float],
    results: list[dict[str, Any]],
    pid_counts: dict[int, int],
) -> dict[str, Any]:
    exec_ms = [float(r["exec_ms"]) for r in results]
    cpu_ms = sum(float(r["cpu_ms"]) for r in results)
    counts = sorted(pid_counts.values())
    pids = {os.getpid()} | set(pid_counts)
    return {
        "engine": "temporal",
        "mode": spec.mode,
        "cores": spec.cores,
        "runs": spec.count,
        "concurrency": spec.concurrency,
        "wall_seconds": round(wall_s, 4),
        "runs_s": round(spec.count / wall_s, 3),
        "sum_exec_ms": round(sum(exec_ms), 2),
        "sum_cpu_ms": cpu_ms,
        "parallel_ratio": round(wall_s * 1000 / cpu_ms, 4) if cpu_ms else None,
        "latency_ms": _quantiles(latencies),
        "exec_ms": _quantiles(exec_ms),
        "pid_counts": {str(k): v for k, v in sorted(pid_counts.items())},
        "pid_balance": {
            "distinct_pids": len(counts),
            "min": counts[0] if counts else 0,
            "max": counts[-1] if counts else 0,
            "min_max_ratio": round(counts[0] / counts[-1], 3)
            if counts and counts[-1]
            else 0.0,
        },
        "worker_memory": _read_rss_swap_kib(pids),
    }


async def _run_single(client: Client, spec: RunSpec) -> dict[str, Any]:
    task_queue = f"qc-scale-{spec.mode}-{spec.cores}-{uuid4().hex[:8]}"
    workflow_cls = CpuScaleAsync if spec.mode == "single_async" else CpuScaleProcess
    activities = [cpu_fit_async] if spec.mode == "single_async" else [cpu_fit_sync]
    executor: ProcessPoolExecutor | None = None
    manager = None
    shared_state_manager: SharedStateManager | None = None
    if spec.mode == "process_pool":
        ctx = multiprocessing.get_context("spawn")
        manager = ctx.Manager()
        shared_state_manager = SharedStateManager.create_from_multiprocessing(manager)
        executor = ProcessPoolExecutor(max_workers=spec.cores, mp_context=ctx)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[workflow_cls],
        activities=activities,
        activity_executor=executor,
        shared_state_manager=shared_state_manager,
        max_concurrent_activities=spec.cores,
        max_concurrent_workflow_tasks=max(1, min(spec.cores, 4)),
    )

    async def execute_one(tag: str) -> tuple[str, dict[str, Any], float]:
        t0 = time.perf_counter()
        result = await client.execute_workflow(
            workflow_cls.run,
            spec.job,
            id=f"{task_queue}-{tag}-{uuid4().hex[:10]}",
            task_queue=task_queue,
        )
        return tag, result, (time.perf_counter() - t0) * 1000.0

    worker_task = asyncio.create_task(worker.run())
    try:
        if spec.warmup > 0:
            await asyncio.gather(
                *(execute_one(f"warm-{i}") for i in range(spec.warmup)),
            )
        sem = asyncio.Semaphore(spec.concurrency)
        latencies: list[float] = []
        results = []
        pid_counts: dict[int, int] = {}
        seen_ids: set[str] = set()

        async def bounded(i: int) -> None:
            async with sem:
                tag = f"run-{i}"
                run_tag, result, elapsed = await execute_one(tag)
                if run_tag in seen_ids:
                    msg = f"Duplicate run tag {run_tag}"
                    raise ValueError(msg)
                seen_ids.add(run_tag)
                if (
                    result["cuts"] != spec.expected_cuts
                    or result["total"] != spec.expected_total
                ):
                    msg = f"Output mismatch in {run_tag}"
                    raise ValueError(msg)
                pid = int(result["pid"])
                pid_counts[pid] = pid_counts.get(pid, 0) + 1
                latencies.append(elapsed)
                results.append(result)

        start = time.perf_counter()
        await asyncio.gather(*(bounded(i) for i in range(spec.count)))
        wall_s = time.perf_counter() - start
        return _build_result(spec, wall_s, latencies, results, pid_counts)
    finally:
        await worker.shutdown()
        await worker_task
        if executor is not None:
            executor.shutdown(wait=True)
        if manager is not None:
            manager.shutdown()


async def _main_async(args: argparse.Namespace) -> list[dict[str, Any]]:
    payload = json.loads(args.job_json)
    expected = json.loads(args.expected_json)
    client = await Client.connect(args.target)
    results = []
    for mode in args.modes:
        for cores in args.cores:
            spec = RunSpec(
                mode=mode,
                cores=cores,
                count=args.count,
                concurrency=max(cores * 2, args.concurrency),
                job=payload,
                expected_cuts=list(expected["cuts"]),
                expected_total=int(expected["total"]),
                warmup=args.warmup,
            )
            results.append(await _run_single(client, spec))
    return results


def main() -> None:
    """Parse CLI arguments and write JSON benchmark results."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument(
        "--modes",
        nargs="+",
        choices=("single_async", "process_pool"),
        default=["single_async", "process_pool"],
    )
    parser.add_argument("--cores", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--count", type=int, default=32)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--job-json", required=True)
    parser.add_argument("--expected-json", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    results = asyncio.run(_main_async(args))
    Path(args.output).write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
