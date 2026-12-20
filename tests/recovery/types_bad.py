# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise invalid activity arguments in the type checker."""

from typing import TYPE_CHECKING

from examples.snapshot import SnapshotRequest, create_snapshot

if TYPE_CHECKING:
    from examples.lab.fakecloud import FakeCloud
    from queuecumber import ActivityContext


async def invalid(ctx: ActivityContext[FakeCloud]) -> None:
    """Exercise invalid handler calls for the negative type test."""
    await create_snapshot("vol-17")
    await create_snapshot(ctx, SnapshotRequest("vol-17"))
