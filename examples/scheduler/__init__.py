# SPDX-FileCopyrightText: Queuecumber contributors

"""Small catalog for route, quota and shared API budget checks."""

import asyncio
from dataclasses import dataclass
from pathlib import Path
from tempfile import gettempdir

from examples.lab.fakecloud import open_cloud
from queuecumber import (
    ActivityContext,
    ActivityError,
    App,
    RetryPolicy,
    UnknownEffect,
    WorkflowContext,
)

app = App("cloud")
app.rate_policy("nova", rate=10, burst=3)
app.rate_policy("export", rate=0.05)


@dataclass(frozen=True)
class Request:
    """Identify the account and resource for a scheduling request."""

    project: str
    disk: str


@app.workflow(name="gpu", queue="gpu", version="2")
async def gpu(x: str) -> str:
    """Route work to the GPU queue."""
    return x


@app.workflow(name="high", priority="high")
async def high(x: str) -> str:
    """Submit a high-priority request."""
    return x


@app.workflow(name="normal", fairness_key=lambda x: x)
async def normal(x: str) -> str:
    """Submit a normal-priority request."""
    return x


@app.workflow(name="low", priority="low")
async def low(x: str) -> str:
    """Submit a low-priority request."""
    return x


@app.workflow(name="reject", lock_key=lambda x: x.disk)
async def reject(x: Request) -> str:
    """Reject a conflicting reservation."""
    return x.disk


@app.workflow(name="wait", lock_key=lambda x: x.disk, lock_mode="WAIT")
async def wait(x: Request) -> str:
    """Wait for a conflicting reservation to close."""
    return x.disk


@app.activity(name="make_disk")
async def make_disk(x: Request) -> str:
    """Prepare storage for a virtual machine."""
    if x.disk == "review":
        raise UnknownEffect
    return x.disk


@app.workflow(
    name="vm",
    concurrency_key=lambda x: x.project,
    concurrency_limit=10,
    limit_name="vm",
)
async def vm(x: Request) -> str:
    """Process one virtual machine request."""
    return await make_disk(x)


@app.workflow(name="batch")
async def batch(ctx: WorkflowContext, x: list[Request]) -> int:
    """Collect results from a bounded group of child workflows."""
    return len(await ctx.gather(*(vm(v) for v in x), concurrency=6))


@app.activity(
    name="call",
    retry=RetryPolicy(max_attempts=2),
    rate_policy="nova",
    rate_key=lambda x: x,
    attempt_timeout=15,
)
async def call(ctx: ActivityContext, x: str) -> str:
    """Acquire a rate permit before an asynchronous request."""
    for _ in range(2):
        async with ctx.rate_limit("nova", key=x):
            pass
    return x


@app.activity(
    name="sync_call",
    rate_policy="nova",
    rate_key=lambda x: x,
    attempt_timeout=15,
)
def sync_call(ctx: ActivityContext, x: str) -> str:
    """Acquire a rate permit from a blocking activity."""
    with ctx.rate_limit_sync("nova", key=x):
        return x


@app.workflow(name="limited")
async def limited(x: str) -> str:
    """Exercise dispatch limits for the selected key."""
    return await sync_call(await call(x))


@app.activity(name="reserve_export", attempt_timeout=60)
async def reserve_export(ctx: ActivityContext, project: str) -> str:
    """Wait for a per-project export slot before submitting any work."""
    try:
        async with ctx.rate_limit("export", key=project):
            return project
    except TimeoutError as error:
        # The provider has not been called, so the outcome is known.
        msg = "EXPORT_SLOT_UNAVAILABLE"
        raise ActivityError(msg) from error


@app.workflow(name="export")
async def export(project: str) -> str:
    """Reserve capacity for an export."""
    return await reserve_export(project)


app.schedule("hourly", normal, "code", tenant="t", interval=3600)


@app.activity(name="guarded", attempt_timeout=30)
async def guarded(ctx: ActivityContext, x: str) -> str:
    """Acquire permits inside the running activity."""
    directory = Path(gettempdir())
    await asyncio.to_thread((directory / "at-permit").touch)
    while True:
        if await asyncio.to_thread((directory / "request").exists):
            break
        await asyncio.sleep(0.02)
    async with ctx.rate_limit("nova", key=x), open_cloud() as cloud:
        return await cloud.create_snapshot(x, ctx.effect_id)


@app.workflow(name="guard")
async def guard(x: str) -> str:
    """Run the guarded activity."""
    return await guarded(x)
