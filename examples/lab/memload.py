# SPDX-FileCopyrightText: Queuecumber contributors

"""Realistic lean/heavy workload application for memory and load benchmarks."""

import asyncio
import json
import os
import time
from collections import deque
from dataclasses import dataclass

from queuecumber import App, WorkflowContext

if os.environ.get("MEMLOAD_HEAVY") == "1":
    import psycopg  # noqa: F401
    import sqlalchemy.ext.asyncio  # noqa: F401

    import queuecumber.settings  # noqa: F401


@dataclass(frozen=True)
class JobSpec:
    """Parameters for one synthetic benchmark activity invocation."""

    delay_ms: int
    churn_kb: int
    survivors: int
    payload: str


@dataclass(frozen=True)
class JobResult:
    """Output returned by synthetic benchmark activities and workflows."""

    pid: int
    pool: str
    bytes_churned: int
    echo: str


# Keep a tiny bounded set of scattered objects alive after churn bursts so
# allocators experience realistic fragmented arena pinning.
_SURVIVORS: deque[object] = deque(maxlen=256)
_CPU_LENGTHS = [100 + (i * 73) % 500 for i in range(60)]
_CPU_CAPACITY = 12_000


def _best_fit(lengths: list[int], capacity: int) -> int:
    last = [0] * (capacity + 1)
    for length in lengths:
        for total in range(capacity, length - 1, -1):
            if not last[total] and (total == length or last[total - length]):
                last[total] = length
    for total in range(capacity, 0, -1):
        if last[total]:
            return total
    return 0


def _apply_churn(churn_kb: int, survivors: int) -> int:
    if churn_kb <= 0:
        return 0
    chunk_count = max(1, churn_kb * 4)  # ~256 bytes per item
    items = [{"i": i, "v": "x" * 180, "t": [i, i + 1]} for i in range(chunk_count)]
    if survivors > 0:
        step = max(1, len(items) // survivors)
        for item in items[::step][:survivors]:
            _SURVIVORS.append(item)
    del items
    return churn_kb * 1024


def _roundtrip(payload: str) -> str:
    doc = json.loads(
        json.dumps({"payload": payload, "items": [{"sku": "A1", "qty": 2}]}),
    )
    return str(doc["payload"])


app = App("cloud")


@app.workflow(name="memload.empty.v1")
async def empty(_ctx: WorkflowContext, value: str) -> str:
    """Return input immediately to measure pure workflow throughput."""
    return value


@app.activity(name="memload.async_io.v1", pool="async_io", idempotent=True)
async def async_io(job: JobSpec) -> JobResult:
    """Simulate a lightweight async I/O task with JSON serialization."""
    echo = _roundtrip(job.payload)
    if job.delay_ms > 0:
        await asyncio.sleep(job.delay_ms / 1000.0)
    return JobResult(pid=os.getpid(), pool="async_io", bytes_churned=0, echo=echo)


@app.activity(name="memload.blocking_io.v1", pool="blocking_io", idempotent=True)
def blocking_io(job: JobSpec) -> JobResult:
    """Simulate a lightweight sync I/O task with optional memory churn."""
    echo = _roundtrip(job.payload)
    churned = _apply_churn(job.churn_kb, job.survivors)
    if job.delay_ms > 0:
        time.sleep(job.delay_ms / 1000.0)
    return JobResult(
        pid=os.getpid(),
        pool="blocking_io",
        bytes_churned=churned,
        echo=echo,
    )


@app.workflow(name="memload.wf_async.v1")
async def wf_async(_ctx: WorkflowContext, job: JobSpec) -> JobResult:
    """Run one async_io activity."""
    return await async_io(job)


@app.workflow(name="memload.wf_sync.v1")
async def wf_sync(_ctx: WorkflowContext, job: JobSpec) -> JobResult:
    """Run one blocking_io activity."""
    return await blocking_io(job)


@dataclass(frozen=True)
class CpuSpec:
    """Parameters for a deterministic CPU-bound small task."""

    repeats: int


@app.activity(name="memload.cpu_sync.v1", pool="blocking_io", idempotent=True)
def cpu_sync(spec: CpuSpec) -> JobResult:
    """Execute deterministic pure-Python DP CPU work on blocking_io."""
    total = 0
    for _ in range(max(1, spec.repeats)):
        total = _best_fit(_CPU_LENGTHS, _CPU_CAPACITY)
    return JobResult(
        pid=os.getpid(),
        pool="blocking_io",
        bytes_churned=total,
        echo="cpu",
    )


@app.workflow(name="memload.wf_cpu.v1")
async def wf_cpu(_ctx: WorkflowContext, spec: CpuSpec) -> JobResult:
    """Run one CPU-bound sync activity."""
    return await cpu_sync(spec)


@app.workflow(name="memload.wf_mixed.v1")
async def wf_mixed(_ctx: WorkflowContext, job: JobSpec) -> JobResult:
    """Exercise workflow, async_io, and blocking_io pools in one run."""
    await async_io(job)
    return await blocking_io(job)
