from examples.snapshot import create_snapshot, SnapshotRequest
from queuecumber import ActivityContext
from examples.fakecloud import FakeCloud


async def invalid(ctx: ActivityContext[FakeCloud]) -> None:
    await create_snapshot("vol-17")
    await create_snapshot(ctx, SnapshotRequest("vol-17"))
