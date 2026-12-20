from examples.lab.fakecloud import FakeCloud
from examples.snapshot import SnapshotRequest, create_snapshot
from queuecumber import ActivityContext


async def invalid(ctx: ActivityContext[FakeCloud]) -> None:
    await create_snapshot("vol-17")
    await create_snapshot(ctx, SnapshotRequest("vol-17"))
