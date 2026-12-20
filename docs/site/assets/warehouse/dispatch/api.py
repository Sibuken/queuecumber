# SPDX-FileCopyrightText: Queuecumber contributors

"""Accept orders and expose their packing status."""

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from queuecumber import Client
from queuecumber.settings import JournalSettings

from .models import Order
from .workflows import app, pack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


class Submission(BaseModel):
    """Validate a warehouse order before starting the transaction."""

    order_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    units: int = Field(strict=True, ge=1, le=100000)


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Share a client and its connection pool for the API process."""
    dsn = JournalSettings().dsn.get_secret_value()
    engine = create_async_engine(
        dsn.replace("postgresql://", "postgresql+psycopg://", 1),
    )
    api.state.client = Client(app, "cloud", "shop", engine)
    try:
        yield
    finally:
        await engine.dispose()


api = FastAPI(lifespan=lifespan)


@api.post("/orders", status_code=202)
async def submit(body: Submission, request: Request) -> dict[str, str]:
    """Create the order and packing run in the same transaction."""
    client = request.app.state.client
    order = Order(body.order_id, body.units)
    async with AsyncSession(client.engine) as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO public.orders (order_id, units) "
                "VALUES (:order_id, :units) ON CONFLICT DO NOTHING",
            ),
            body.model_dump(),
        )
        saved = await session.execute(
            text(
                "SELECT units, run_id FROM public.orders "
                "WHERE order_id = :id FOR UPDATE",
            ),
            {"id": order.order_id},
        )
        units, run_id = saved.one()
        if units != order.units:
            raise HTTPException(409, "Order quantity changed")
        if run_id is None:
            handle = await client.start(
                pack,
                order,
                session=session,
                idempotency_key="pack-" + order.order_id,
            )
            run_id = handle.run_id
            await session.execute(
                text("UPDATE public.orders SET run_id = :run WHERE order_id = :id"),
                {"run": run_id, "id": order.order_id},
            )
    return {"run_id": str(run_id), "status": f"/orders/{order.order_id}"}


@api.get("/orders/{order_id}")
async def status(order_id: str, request: Request) -> dict[str, str | int | None]:
    """Return the box count once packing succeeds."""
    client = request.app.state.client
    async with client.engine.connect() as conn:
        run_id = await conn.scalar(
            text("SELECT run_id FROM public.orders WHERE order_id = :id"),
            {"id": order_id},
        )
    if run_id is None:
        raise HTTPException(404, "Unknown order")
    handle = await client.get_run(str(run_id))
    state = await handle.status()
    boxes = await handle.result(timeout=5) if state == "SUCCEEDED" else None
    return {"state": state, "boxes": boxes}
