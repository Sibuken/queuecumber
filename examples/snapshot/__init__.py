from collections.abc import AsyncIterator
from dataclasses import dataclass

from examples.lab.fakecloud import FakeCloud, open_cloud
from queuecumber import ActivityContext, App, WorkflowContext

app = App(name="cloud")


@dataclass(frozen=True)
class SnapshotRequest:
    volume_id: str


@app.lifespan(pool="async_io")
async def services() -> AsyncIterator[FakeCloud]:
    async with open_cloud() as cloud:
        yield cloud


@app.activity(name="cloud.create_snapshot.v1", idempotent=True)
async def create_snapshot(
    ctx: ActivityContext[FakeCloud], request: SnapshotRequest
) -> str:
    return await ctx.resources.create_snapshot(
        request.volume_id, idempotency_key=ctx.effect_id
    )


@app.activity(name="cloud.get_snapshot_status.v1", idempotent=True)
async def get_snapshot_status(ctx: ActivityContext[FakeCloud], snapshot_id: str) -> str:
    return await ctx.resources.get_snapshot_status(snapshot_id)


@app.workflow(name="cloud.prepare_snapshot.v1")
async def prepare_snapshot(ctx: WorkflowContext, request: SnapshotRequest) -> str:
    snapshot_id = await create_snapshot(request)
    for check in range(60):
        status = await get_snapshot_status(snapshot_id)
        if status == "available":
            return snapshot_id
        if status != "creating":
            raise ValueError(f"Unexpected snapshot status {status}")
        if check < 59:
            await ctx.sleep(seconds=5)
    raise TimeoutError("Snapshot still pending")


from queuecumber import RetryPolicy  # noqa: E402


@app.activity(name="cloud.unsafe.v1")
async def unsafe(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    return await ctx.resources.create_snapshot(request.volume_id)


@app.workflow(name="cloud.review.v1")
async def review(ctx: WorkflowContext, request: SnapshotRequest) -> str:
    return await unsafe(request)


@app.activity(name="cloud.safe.v1", idempotent=True, retry=RetryPolicy(max_attempts=2))
async def safe(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    return await ctx.resources.create_snapshot(
        request.volume_id, idempotency_key=ctx.effect_id
    )


@app.workflow(name="cloud.recover.v1")
async def recover(ctx: WorkflowContext, request: SnapshotRequest) -> str:
    return await safe(request)


async def check_effect(
    ctx: ActivityContext[FakeCloud], request: SnapshotRequest
) -> str:
    return await ctx.resources.lookup(request.volume_id)


@app.activity(
    name="cloud.checked.v1", retry=RetryPolicy(max_attempts=2), reconcile=check_effect
)
async def checked(ctx: ActivityContext[FakeCloud], request: SnapshotRequest) -> str:
    return await ctx.resources.create_snapshot(request.volume_id)


def record_snapshot(conn, run_id: str, actor: str, request: SnapshotRequest) -> None:
    """Business record in the same transaction as the manual start."""
    conn.execute(
        "insert into manual_operations values(%s,%s,%s)",
        (run_id, request.volume_id, actor),
    )


app.manual_starts[prepare_snapshot.name] = record_snapshot


@app.workflow(name="cloud.approval.v1", signals=(str,))
async def await_approval(ctx: WorkflowContext, request: SnapshotRequest) -> str:
    return await ctx.wait_signal(str)
