# SPDX-FileCopyrightText: Queuecumber contributors

"""Small workflows used by the PostgreSQL acceptance suite."""

import asyncio
from dataclasses import dataclass

from examples.lab.fakecloud import open_cloud
from queuecumber import (
    ActivityContext,
    ActivityError,
    App,
    OnFailure,
    RetryPolicy,
    TemporaryFailure,
    UnknownEffect,
    WorkflowContext,
)

app = App("cloud")


@dataclass(frozen=True)
class Approval:
    """Identify the approved project."""

    project: str


@app.activity(name="release", idempotent=True)
async def release(value: str) -> str:
    """Release the reservation for a failed operation."""
    return value


@app.activity(
    name="delete",
    idempotent=True,
    retry=RetryPolicy(max_attempts=2, initial_delay_ms=10, jitter="full"),
)
async def delete(_ctx: ActivityContext, value: str) -> str:
    """Delete the provisioned resource during compensation."""
    if value == "stop":
        raise TemporaryFailure
    return value


@app.activity(name="provision", attempt_timeout=2, heartbeat_timeout=0.5)
async def provision(ctx: ActivityContext, value: str) -> str:
    """Simulate a provider operation and report progress."""
    if value == "review":
        raise UnknownEffect
    if value == "fail":
        msg = "REFUSED"
        raise ActivityError(msg)
    if value == "silent":
        await asyncio.sleep(4)
    for _ in range(40 if value in ("long", "cancel") else 7):
        if ctx.cancel_requested:
            return "observed"
        await ctx.heartbeat()
        await asyncio.sleep(0.1)
    return value


@app.workflow(name="vm", signals=(Approval,))
async def vm(ctx: WorkflowContext, x: str) -> str:
    """Process one virtual machine request."""
    if x == "bad":
        raise ValueError
    if x == "wait":
        return (await ctx.wait_signal(Approval)).project
    if x == "review":
        return await provision(x)
    if x == "rollback":
        ctx.defer(release, x)
        raise ValueError
    return x


@app.workflow(name="batch")
async def batch(ctx: WorkflowContext, x: list[str]) -> list[str]:
    """Collect results from a bounded group of child workflows."""
    rows = await ctx.gather(*(vm(v) for v in x), concurrency=10)
    return [str(row.result) if row.error is None else "failed" for row in rows]


@app.workflow(name="spawn")
async def spawn(ctx: WorkflowContext, x: str) -> str:
    """Start a child and optionally await its result."""
    handle = await ctx.spawn(vm(x))
    if x == "wait":
        return "done"
    return await handle.result()


@app.workflow(
    name="compensated_parent",
    signals=(Approval,),
    lock_key=lambda x: x,
    lock_mode="WAIT",
    concurrency_key=lambda x: x,
    concurrency_limit=2,
)
async def compensated_parent(ctx: WorkflowContext, x: str) -> str:
    """Hold a reservation until both children and any required reversal finish."""
    ctx.defer(release, x)
    await ctx.spawn(vm("bad"))
    await ctx.spawn(vm("ok"))
    if x == "rollback":
        raise ValueError
    return "done"


@app.workflow(name="approval", signals=(Approval,))
async def approval(ctx: WorkflowContext, _x: str) -> str:
    """Wait for a project approval with a deadline."""
    try:
        return (await ctx.wait_signal(Approval, timeout=60)).project
    except TimeoutError:
        return "expired"


@app.activity(name="undo_numeric", idempotent=True)
async def undo_numeric(value: dict) -> dict:
    """Accept a numeric compensation payload."""
    return value


@app.workflow(name="numeric_compensation")
async def numeric_compensation(ctx: WorkflowContext, case: str) -> str:
    """Create the number before its first round trip through the journal."""
    value = {"negative_zero": -0.0, "exponent": 1e16}[case]
    ctx.defer(undo_numeric, {"value": value})
    await ctx.sleep(seconds=0.1)
    return "ok"


@app.workflow(name="saga")
async def saga(ctx: WorkflowContext, x: str) -> str:
    """Exercise compensation order and failure policies."""
    ctx.defer(release, x)
    if x == "continue":
        ctx.defer(delete, "stop", on_failure=OnFailure.CONTINUE)
    else:
        ctx.defer(delete, x)
    if x == "explicit":
        await ctx.compensate()
        await ctx.compensate()
        return x
    return await provision("fail")


@app.workflow(
    name="sync",
    deduplication_key=lambda value: value[0],
    queue_timeout=30,
    workflow_timeout=1200,
)
async def sync(ctx: WorkflowContext, x: str) -> str:
    """Synchronize a resource under a deduplication key."""
    await ctx.now()
    return await provision(x)


@app.activity(name="create", idempotent=True)
async def create(ctx: ActivityContext, value: str) -> str:
    """Record an order and its workflow start together."""
    async with open_cloud() as cloud:
        return await cloud.create_snapshot(value, ctx.effect_id)


@app.activity(
    name="check",
    idempotent=True,
    retry=RetryPolicy(max_attempts=2, initial_delay_ms=60000, max_delay_ms=60000),
)
async def check(value: str) -> str:
    """Check the expected result or request a retry."""
    async with open_cloud() as cloud:
        if await cloud.get_snapshot_status(value) != "available":
            raise TemporaryFailure
        return value


@app.workflow(name="switch", workflow_timeout=1200)
async def switch(ctx: WorkflowContext, x: str) -> str:
    """Wait for snapshot readiness before switching."""
    await ctx.now()
    return await check(await create(x))
