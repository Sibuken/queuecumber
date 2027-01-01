# SPDX-FileCopyrightText: Queuecumber contributors

"""Deliver two provider events through one managed definition."""

import asyncio
import json

from sqlalchemy.ext.asyncio import create_async_engine

from examples.managed_subscriptions import app, attach, events
from examples.managed_subscriptions.lab import Lab, local_lab
from queuecumber import Client


async def run(lab: Lab) -> None:
    """Install both bindings while the worker is already running."""
    engine = create_async_engine(lab.dsn.replace("postgresql:", "postgresql+psycopg:"))
    client = Client(app, "cloud", "storage", engine, authorize=lab.authorize)
    try:
        for region in lab.ports:
            change = await client.subscriptions.upsert(
                region,
                subscription=events,
                connection=lab.connection(region),
                generation=1,
            )
            await client.subscriptions.wait_running(
                region,
                revision=change.revision,
                timeout=30,
            )
            print(f"{region} reader ready")

        for region in lab.ports:
            disk = "d-7"
            handle = await client.start(
                attach,
                disk,
                workflow_id=f"disk/{region}/{disk}",
            )
            body = {
                "type": "disk.ready",
                "event_id": "evt-91",
                "operation": handle.run_id,
                "state": "READY",
            }
            if region == "east":
                message = {**body, "disk": disk}
            else:
                message = {"message": json.dumps({**body, "volume": disk})}
            await asyncio.to_thread(lab.publish, region, message)
            print(f"{region} {await handle.result(timeout=30)}")
            await client.subscriptions.remove(region, generation=2)
    finally:
        await client.aclose()
        await engine.dispose()


if __name__ == "__main__":
    with local_lab() as lab:
        asyncio.run(run(lab))
