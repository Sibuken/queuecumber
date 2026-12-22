# SPDX-FileCopyrightText: Queuecumber contributors

"""Calibrated pure-Python CPU and async I/O handlers for scaling benchmarks."""

import asyncio
import os
import time
from dataclasses import dataclass

from examples.workloads.cpu_bound import BAR_MM, best_fit
from queuecumber import App, WorkflowContext

# 60 deterministic piece lengths summing well past one 12_000 mm bar (~15 ms/call
# on Python 3.14). Exact cuts depend deterministically on the DP traversal.
CALIBRATION_LENGTHS = [100 + (i * 73) % 500 for i in range(60)]


@dataclass(frozen=True)
class CpuJob:
    """Deterministic subset-sum workload executed on the isolated pool."""

    lengths: list[int]
    capacity: int
    repeats: int


@dataclass(frozen=True)
class CpuResult:
    """Verified CPU task output including executing process identity."""

    cuts: list[int]
    total: int
    repeats: int
    pid: int
    exec_ms: float
    cpu_ms: float


@dataclass(frozen=True)
class IoResult:
    """Latency probe output executed on the async_io pool."""

    delay_ms: int
    pid: int
    exec_ms: float


def run_cpu_job(job: CpuJob) -> CpuResult:
    """Execute the deterministic best-fit solver for the requested repeats."""
    if job.repeats < 1:
        msg = "repeats must be positive"
        raise ValueError(msg)
    start = time.perf_counter()
    cpu_start = time.process_time_ns()
    cuts: list[int] = []
    for _ in range(job.repeats):
        cuts = best_fit(job.lengths, job.capacity)
    cpu_ms = (time.process_time_ns() - cpu_start) / 1_000_000
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    return CpuResult(
        cuts=cuts,
        total=sum(cuts),
        repeats=job.repeats,
        pid=os.getpid(),
        exec_ms=float(elapsed_ms),
        cpu_ms=cpu_ms,
    )


def calibrate_repeats(
    target_ms: float,
    lengths: list[int] | None = None,
    capacity: int = BAR_MM,
    samples: int = 3,
) -> int:
    """Pick a repeat count whose pure-Python runtime matches target_ms."""
    if target_ms <= 0 or samples < 1:
        msg = "target_ms and samples must be positive"
        raise ValueError(msg)
    pieces = CALIBRATION_LENGTHS if lengths is None else lengths
    best_fit(pieces, capacity)
    start = time.perf_counter()
    for _ in range(samples):
        best_fit(pieces, capacity)
    single_ms = ((time.perf_counter() - start) * 1000.0) / samples
    return max(1, round(target_ms / max(single_ms, 0.001)))


app = App("cloud")


@app.activity(name="cloud.cpu_fit.v1", pool="isolated", idempotent=True)
def cpu_fit(job: CpuJob) -> CpuResult:
    """Run deterministic pure-Python optimization in an isolated subprocess."""
    return run_cpu_job(job)


@app.workflow(name="cloud.cpu_scale.v1")
async def cpu_scale(_ctx: WorkflowContext, job: CpuJob) -> CpuResult:
    """Dispatch one calibrated CPU job to the isolated pool."""
    return await cpu_fit(job)


@app.activity(name="cloud.io_probe.v1", pool="async_io", idempotent=True)
async def io_probe(delay_ms: int) -> IoResult:
    """Simulate a bounded asynchronous I/O wait."""
    if delay_ms < 0:
        msg = "delay_ms must be non-negative"
        raise ValueError(msg)
    start = time.perf_counter()
    await asyncio.sleep(delay_ms / 1000.0)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    return IoResult(delay_ms=delay_ms, pid=os.getpid(), exec_ms=float(elapsed_ms))


@app.workflow(name="cloud.io_scale.v1")
async def io_scale(_ctx: WorkflowContext, delay_ms: int) -> IoResult:
    """Dispatch one async I/O probe to the async_io pool."""
    return await io_probe(delay_ms)
