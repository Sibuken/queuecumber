# SPDX-FileCopyrightText: Queuecumber contributors

"""The business operation is identical in both engines and the direct HTTP path."""

import asyncio
import os
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class Shipment:
    """Describe the shipment sent to the carrier."""

    order_id: str
    delay_ms: int


@dataclass(frozen=True)
class Receipt:
    """Represent a carrier response for the caller."""

    label: str
    started_ns: int
    finished_ns: int
    pid: int


async def quote(shipment: Shipment) -> Receipt:
    """Calculate the carrier price for a shipment."""
    started = time.time_ns()
    # Stand in for a read-only carrier API. No network request or purchase.
    await asyncio.sleep(shipment.delay_ms / 1000)
    label = f"GROUND / {shipment.order_id.upper()}"
    return Receipt(label, started, time.time_ns(), os.getpid())
