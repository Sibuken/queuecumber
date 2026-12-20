# SPDX-FileCopyrightText: Queuecumber contributors

"""Produce diagnostic events for the observability tests."""

from examples.snapshot import SnapshotRequest, app
from queuecumber import RetryPolicy, TemporaryFailure, WorkflowContext
from queuecumber.diagnostics import attempt_number, log


@app.activity(
    name="cloud.noise.v1",
    idempotent=True,
    retry=RetryPolicy(max_attempts=2, initial_delay_ms=100),
)
async def noise(_value: SnapshotRequest) -> str:
    """Emit a burst of diagnostic records."""
    if attempt_number() == 1:
        raise TemporaryFailure
    for i in range(1000):
        log(str(i) + "-" + "x" * 350 + " password=do-not-log")
    return "done"


@app.workflow(name="cloud.noisy.v1")
async def noisy(ctx: WorkflowContext, value: SnapshotRequest) -> str:
    """Run the logging workload under workflow supervision."""
    result = await noise(value)
    await ctx.sleep(seconds=0.1)
    return result


@app.workflow(name="vm")
async def vm(_ctx: WorkflowContext, value: str) -> str:
    """Process one virtual machine request."""
    return value


@app.workflow(name="batch")
async def batch(ctx: WorkflowContext, values: list[str]) -> list[str]:
    """Collect results from a bounded group of child workflows."""
    rows = await ctx.gather(*(vm(v) for v in values), concurrency=10)
    return [str(item.result) for item in rows]
