# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-303. Deliver a broker message in a fresh process without a local run ID."""

import asyncio
import os
import sys

from sqlalchemy.ext.asyncio import create_async_engine

from examples.vm_batch import Approval, app
from queuecumber import Client


async def deliver(address: str) -> int:
    """Open a new pool and return the committed sequence for the same event."""
    engine = create_async_engine(
        os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql:",
            "postgresql+psycopg:",
        ),
    )
    try:
        client = Client(app, "cloud", "tenant", engine)
        return await client.signal_by_workflow_id(
            workflow_id=address,
            signal_id="event",
            value=Approval("ok"),
        )
    finally:
        await engine.dispose()


if __name__ == "__main__":
    print(asyncio.run(deliver(sys.argv[1])))  # noqa: T201 - Parent observes the receipt.
