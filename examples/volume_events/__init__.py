# SPDX-FileCopyrightText: Queuecumber contributors

"""Wait for a storage provider to confirm a volume resize."""

from dataclasses import dataclass

from examples.application import app
from queuecumber import WorkflowContext


@dataclass(frozen=True)
class VolumeUpdated:
    """A provider reports the new capacity in GiB."""

    size_gib: int


@app.workflow(name="demo.resize-volume.v1", signals=(VolumeUpdated,))
async def resize(ctx: WorkflowContext, target_gib: int) -> int:
    """Confirm the requested capacity, even if the notification arrived early."""
    event = await ctx.wait_signal(VolumeUpdated, timeout=300)
    if event.size_gib != target_gib:
        msg = "The provider reported an unexpected capacity"
        raise ValueError(msg)
    return event.size_gib
