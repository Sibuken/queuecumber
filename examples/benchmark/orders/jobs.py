# SPDX-FileCopyrightText: Queuecumber contributors

"""The same carrier request and PostgreSQL update run in both workers."""

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from http import HTTPStatus
from http.client import HTTPConnection, HTTPSConnection
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from examples.settings import CarrierSettings, OrderBenchmarkSettings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(frozen=True)
class ShipmentBatch:
    """Group the orders submitted by one API request."""

    ids: list[str]
    delay_ms: int


def quote(url: str, key: str, units: int, delay_ms: int) -> int:
    """Calculate the carrier price for a shipment."""
    endpoint = urlsplit(url)
    if endpoint.scheme not in {"http", "https"} or not endpoint.hostname:
        msg = "Expected an HTTP or HTTPS carrier URL"
        raise ValueError(msg)
    factory = HTTPSConnection if endpoint.scheme == "https" else HTTPConnection
    with closing(factory(endpoint.hostname, endpoint.port, timeout=15)) as conn:
        conn.request(
            "POST",
            endpoint.path.rstrip("/") + "/quote",
            body=json.dumps({"id": key, "units": units, "delay_ms": delay_ms}).encode(),
            headers={"Content-Type": "application/json"},
        )
        with conn.getresponse() as response:
            if not HTTPStatus.OK <= response.status < HTTPStatus.MULTIPLE_CHOICES:
                msg = f"Carrier returned HTTP {response.status}"
                raise RuntimeError(msg)
            body = json.load(response)
    if body["id"] != key:
        msg = "Unexpected carrier order ID"
        raise ValueError(msg)
    return body["cents"]


@asynccontextmanager
async def order_database() -> AsyncGenerator[AsyncEngine | None]:
    """Own a bounded connection pool for this event loop only."""
    size = OrderBenchmarkSettings().order_pool_size
    if size is None:
        # Other examples import the same catalog without running the carrier.
        yield None
        return
    from sqlalchemy.ext.asyncio import create_async_engine  # noqa: PLC0415
    from sqlalchemy.pool import NullPool  # noqa: PLC0415

    dsn = CarrierSettings().dsn.get_secret_value()
    url = dsn.replace("postgresql://", "postgresql+psycopg://")
    engine = (
        create_async_engine(url, pool_size=size, max_overflow=0)
        if size
        else create_async_engine(url, poolclass=NullPool)
    )
    try:
        yield engine
    finally:
        await engine.dispose()


async def process(batch: ShipmentBatch, engine: AsyncEngine | None) -> int:
    """Request quotes for all orders in the batch."""
    if engine is None:
        msg = "Configure DEMO_ORDER_POOL_SIZE for the order benchmark"
        raise RuntimeError(msg)
    cfg = CarrierSettings()
    # Return the connection before waiting on HTTP.
    async with engine.connect() as conn:
        result = await conn.exec_driver_sql(
            "select id, units from load_orders where id=any(%s) and status='pending'",
            (batch.ids,),
        )
        orders = result.mappings().all()

    async def deliver(key: str, units: int) -> None:
        start = time.perf_counter_ns()
        cents = await asyncio.to_thread(quote, cfg.url, key, units, batch.delay_ms)
        elapsed = (time.perf_counter_ns() - start) / 1e6
        async with engine.begin() as db:
            await db.exec_driver_sql(
                """update load_orders set status='quoted', cents=%s, carrier_ms=%s,
                worker_pid=%s where id=%s and status='pending'""",
                (cents, elapsed, os.getpid(), key),
            )

    async with asyncio.TaskGroup() as tasks:
        for order in orders:
            tasks.create_task(deliver(order["id"], order["units"]))
    return len(orders)
