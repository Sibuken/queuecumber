# SPDX-FileCopyrightText: Queuecumber contributors

"""Warehouse worker. The HTTP application imports the same definition."""

from dataclasses import dataclass

from examples.application import app
from queuecumber import WorkflowContext


@dataclass(frozen=True)
class Parcel:
    """Describe the shipment to pack."""

    order_id: str
    units: int


@app.activity(name="demo.pack.v1", idempotent=True)
async def pack(parcel: Parcel) -> str:
    """Prepare the order for dispatch."""
    from sqlalchemy.dialects.postgresql import insert  # noqa: PLC0415

    from examples.fastapi_sqlalchemy.storage import (  # noqa: PLC0415
        business_engine,
        packing_slips,
    )

    boxes = (parcel.units + 9) // 10
    # A worker may crash after commit. A retry must reuse the same slip.
    engine = business_engine()
    try:
        async with engine.begin() as conn:
            await conn.execute(
                insert(packing_slips)
                .values(order_id=parcel.order_id, boxes=boxes)
                .on_conflict_do_nothing(index_elements=[packing_slips.c.order_id]),
            )
    finally:
        await engine.dispose()
    return f"{parcel.order_id}: {boxes} box(es)"


@app.workflow(name="demo.order.v1")
async def fulfill(_ctx: WorkflowContext, parcel: Parcel) -> str:
    """Complete the requested shipment work."""
    return await pack(parcel)
