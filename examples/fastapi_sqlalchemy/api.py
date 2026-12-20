"""Orders and delivery requests commit together in the application database."""

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import Column, Integer, MetaData, Table, Text, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from examples.application import app
from examples.fastapi_sqlalchemy.workflows import Parcel, fulfill
from queuecumber import Client
from queuecumber.outbox import enqueue

metadata = MetaData()
orders = Table(
    "orders",
    metadata,
    Column("id", Text, primary_key=True),
    Column("units", Integer, nullable=False),
)


class Order(BaseModel):
    order_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    units: int = Field(strict=True, ge=1, le=10000)


@asynccontextmanager
async def lifespan(api: FastAPI):
    url = os.environ["QUEUECUMBER_OUTBOX_DSN"].replace(
        "postgresql://", "postgresql+psycopg://"
    )
    engine = create_async_engine(url)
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
async def create(order: Order, request: Request):
    async with AsyncSession(request.app.state.engine) as session, session.begin():
        created = await session.scalar(
            insert(orders)
            .values(id=order.order_id, units=order.units)
            .on_conflict_do_nothing()
            .returning(orders.c.id)
        )
        if created is None:
            units = await session.scalar(
                select(orders.c.units).where(orders.c.id == order.order_id)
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
async def status(order_id: str, request: Request):
    async with request.app.state.engine.connect() as conn:
        row = (
            await conn.execute(
                text("""select accepted,review from qc_starts
            where namespace='cloud' and tenant='shop' and workflow=:workflow and request_key=:key"""),
                dict(workflow=fulfill.name, key=f"pack-{order_id}"),
            )
        ).one_or_none()
    if row is None:
        raise HTTPException(404, "Unknown order")
    state = "review" if row.review else ("accepted" if row.accepted else "pending")
    return {"order_id": order_id, "delivery": state, "run_id": row.accepted}
