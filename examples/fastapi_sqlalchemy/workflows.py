"""Pure worker module. The HTTP application imports the same definition."""

from dataclasses import dataclass

from examples.application import app
from queuecumber import WorkflowContext


@dataclass(frozen=True)
class Parcel:
    order_id: str
    units: int


@app.activity(name="demo.pack.v1", idempotent=True)
async def pack(parcel: Parcel) -> str:
    boxes = (parcel.units + 9) // 10
    return f"{parcel.order_id}: {boxes} box(es)"


@app.workflow(name="demo.order.v1")
async def fulfill(ctx: WorkflowContext, parcel: Parcel) -> str:
    return await pack(parcel)
