# SPDX-FileCopyrightText: Queuecumber contributors

"""Release lab handlers. No external effects."""

import asyncio

from examples.lab.runtime import app
from queuecumber import RetryPolicy, TemporaryFailure, WorkflowContext
from queuecumber.diagnostics import attempt_number, log


@app.activity(
    name="cloud.delay.v1",
    attempt_timeout=1020,
    idempotent=True,
    retry=RetryPolicy(max_attempts=3, initial_delay_ms=12000, max_delay_ms=12000),
)
async def delay(value: str) -> str:
    """Wait for the requested interval."""
    if value == "retry" and attempt_number() == 1:
        raise TemporaryFailure
    log("release activity")
    await asyncio.sleep({"long": 900, "io": 0.1, "recover": 60}.get(value, 0))
    return value


@app.workflow(name="cloud.release.v1")
async def release(ctx: WorkflowContext, value: str) -> str:
    """Release the reservation for a failed operation."""
    if value == "timer":
        await ctx.sleep(seconds=12)
    return await delay(value)


@app.workflow(name="cloud.empty.v1")
async def empty(_ctx: WorkflowContext, value: str) -> str:
    """Measure the minimum workflow activation cost."""
    return value


@app.activity(
    name="cloud.recovery.v1",
    attempt_timeout=90,
    idempotent=True,
    retry=RetryPolicy(max_attempts=2, initial_delay_ms=100),
)
async def recovery(value: str) -> str:
    """Perform repeatable work during worker loss."""
    if attempt_number() == 1:
        await asyncio.sleep(60)
    return value


@app.workflow(name="cloud.recovery_probe.v1")
async def recovery_probe(_ctx: WorkflowContext, value: str) -> str:
    """Run a recovery probe for a lost worker."""
    return await recovery(value)


@app.workflow(name="cloud.observe.v1", signals=(str,))
async def observe(ctx: WorkflowContext, value: str) -> str:
    """Record the observer probe result."""
    await ctx.sleep(seconds=600)
    return value


@app.workflow(name="cloud.clock.v1")
async def timer_probe(ctx: WorkflowContext, value: str) -> str:
    """Schedule one timer and observe its completion."""
    await ctx.sleep(seconds=0.25)
    return value
