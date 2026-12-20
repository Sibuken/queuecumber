# SPDX-FileCopyrightText: Queuecumber contributors

"""The same carrier request and PostgreSQL update run in both workers."""

import asyncio
import json
import os
import time
from contextlib import closing
from dataclasses import dataclass
from http import HTTPStatus
from http.client import HTTPConnection, HTTPSConnection
from urllib.parse import urlsplit

import psycopg

from examples.settings import CarrierSettings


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


async def process(batch: ShipmentBatch) -> int:
    """Request quotes for all orders in the batch."""
    cfg = CarrierSettings()
    dsn = cfg.dsn.get_secret_value()
    # Read committed quantities and release the connection before waiting on HTTP.
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        orders = await (
            await conn.execute(
                "select id, units from load_orders where id=any(%s) and "
                "status='pending'",
                (batch.ids,),
            )
        ).fetchall()

    async def deliver(key: str, units: int) -> None:
        start = time.perf_counter_ns()
        cents = await asyncio.to_thread(quote, cfg.url, key, units, batch.delay_ms)
        elapsed = (time.perf_counter_ns() - start) / 1e6
        async with await psycopg.AsyncConnection.connect(dsn) as db:
            await db.execute(
                """update load_orders set status='quoted', cents=%s, carrier_ms=%s,
                worker_pid=%s where id=%s and status='pending'""",
                (cents, elapsed, os.getpid(), key),
            )

    async with asyncio.TaskGroup() as tasks:
        for key, units in orders:
            tasks.create_task(deliver(key, units))
    return len(orders)
