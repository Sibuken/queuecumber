# SPDX-FileCopyrightText: Queuecumber contributors

"""Cloud snapshot workflows and manual start hooks."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

from examples.lab.fakecloud import FakeCloud, open_cloud
from queuecumber import ActivityContext, App, RetryPolicy, WorkflowContext

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    import psycopg

app = App(name="cloud")


@dataclass(frozen=True)
class SnapshotRequest:
    """Identify the volume being snapshotted."""

    volume_id: str


@app.lifespan(pool="async_io")
async def services() -> AsyncIterator[FakeCloud]:
    """Open resources for one activity executor."""
    async with open_cloud() as cloud:
        yield cloud


@app.activity(name="cloud.create_snapshot.v1", idempotent=True)
async def create_snapshot(
    ctx: ActivityContext[FakeCloud],
    request: SnapshotRequest,
) -> str:
    """Create a snapshot with a stable operation key."""
    return await ctx.resources.create_snapshot(
        request.volume_id,
        idempotency_key=ctx.effect_id,
    )


@app.activity(name="cloud.get_snapshot_status.v1", idempotent=True)
async def get_snapshot_status(ctx: ActivityContext[FakeCloud], snapshot_id: str) -> str:
    """Read the provider state for a snapshot."""
    return await ctx.resources.get_snapshot_status(snapshot_id)


@app.workflow(name="cloud.prepare_snapshot.v1")
async def prepare_snapshot(ctx: WorkflowContext, request: SnapshotRequest) -> str:
    """Create a snapshot and wait for availability."""
    snapshot_id = await create_snapshot(request)
    max_checks = 60
    for check in range(max_checks):
        status = await get_snapshot_status(snapshot_id)
        if status == "available":
            return snapshot_id
        if status != "creating":
            msg = f"Unexpected snapshot status {status}"
            raise ValueError(msg)
        if check + 1 < max_checks:
            await ctx.sleep(seconds=5)
    msg = "Snapshot still pending"
    raise TimeoutError(msg)


@app.activity(name="cloud.unsafe.v1")
async def unsafe(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    """Exercise a write with an uncertain outcome."""
    return await ctx.resources.create_snapshot(request.volume_id)


@app.workflow(name="cloud.review.v1")
async def review(_ctx: WorkflowContext, request: SnapshotRequest) -> str:
    """Expose an uncertain operation for manual review."""
    return await unsafe(request)


@app.activity(name="cloud.safe.v1", idempotent=True, retry=RetryPolicy(max_attempts=2))
async def safe(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    """Perform an idempotent provider operation."""
    return await ctx.resources.create_snapshot(
        request.volume_id,
        idempotency_key=ctx.effect_id,
    )


@app.workflow(name="cloud.recover.v1")
async def recover(_ctx: WorkflowContext, request: SnapshotRequest) -> str:
    """Resume work after an uncertain response."""
    return await safe(request)


async def check_effect(
    ctx: ActivityContext[FakeCloud],
    request: SnapshotRequest,
) -> str:
    """Look up the original provider operation."""
    return await ctx.resources.lookup(request.volume_id)


@app.activity(
    name="cloud.checked.v1",
    retry=RetryPolicy(max_attempts=2),
    reconcile=check_effect,
)
async def checked(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    """Run a write with a reconciliation handler."""
    return await ctx.resources.create_snapshot(request.volume_id)


def record_snapshot(
    conn: psycopg.Connection,
    run_id: str,
    actor: str,
    request: SnapshotRequest,
) -> None:
    """Record the business operation in the manual start transaction."""
    conn.execute(
        "insert into snapshot_example.manual_operations(run_id,volume_id,actor) "
        "values(%s,%s,%s)",
        (run_id, request.volume_id, actor),
    )


app.manual_starts[prepare_snapshot.name] = record_snapshot


@app.workflow(name="cloud.approval.v1", signals=(str,))
async def await_approval(ctx: WorkflowContext, _request: SnapshotRequest) -> str:
    """Wait for the operator decision on this snapshot."""
    return await ctx.wait_signal(str)
