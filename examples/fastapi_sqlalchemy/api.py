# SPDX-FileCopyrightText: Queuecumber contributors

"""Orders and delivery requests commit together in the application database."""

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from examples.application import app
from examples.fastapi_sqlalchemy.storage import (
    business_engine,
    metadata,
    orders,
    packing_slips,
)
from examples.fastapi_sqlalchemy.workflows import Parcel, fulfill
from queuecumber import Client
from queuecumber.outbox import OutboxStart, enqueue

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class Order(BaseModel):
    """Validate an incoming order before submitting work."""

    order_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    units: int = Field(strict=True, ge=1, le=10000)


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Open shared resources once per API process."""
    engine = business_engine()
    try:
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        api.state.engine = engine
        api.state.client = Client(app, "cloud", "shop", engine)
        yield
    finally:
        await engine.dispose()


api = FastAPI(lifespan=lifespan)


@api.post("/orders", status_code=202)
async def create(order: Order, request: Request) -> dict[str, str]:
    """Record an order and its workflow start together."""
    async with AsyncSession(request.app.state.engine) as session, session.begin():
        created = await session.scalar(
            insert(orders)
            .values(id=order.order_id, units=order.units)
            .on_conflict_do_nothing()
            .returning(orders.c.id),
        )
        if created is None:
            units = await session.scalar(
                select(orders.c.units).where(orders.c.id == order.order_id),
            )
            if units != order.units:
                raise HTTPException(409, "Order already exists with different units")
        await enqueue(
            session,
            request.app.state.client,
            fulfill,
            Parcel(order.order_id, order.units),
            key=f"pack-{order.order_id}",
        )
    return {"order_id": order.order_id, "status_url": f"/orders/{order.order_id}"}


@api.get("/orders/{order_id}")
async def status(order_id: str, request: Request) -> dict[str, object]:
    """Read the current state of a submitted order."""
    query = (
        select(OutboxStart.accepted, OutboxStart.review, packing_slips.c.boxes)
        .select_from(OutboxStart)
        .outerjoin(packing_slips, packing_slips.c.order_id == order_id)
        .where(
            OutboxStart.namespace == "cloud",
            OutboxStart.tenant == "shop",
            OutboxStart.workflow == fulfill.name,
            OutboxStart.request_key == f"pack-{order_id}",
        )
    )
    async with AsyncSession(request.app.state.engine) as session:
        row = (await session.execute(query)).one_or_none()
    if row is None:
        raise HTTPException(404, "Unknown order")
    state = "review" if row.review else ("accepted" if row.accepted else "pending")
    return {
        "order_id": order_id,
        "delivery": state,
        "run_id": row.accepted,
        "boxes": row.boxes,
    }
