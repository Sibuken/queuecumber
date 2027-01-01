# SPDX-FileCopyrightText: Queuecumber contributors

"""Start imports and signal attachments through one managed definition."""

import asyncio
import json

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from examples.managed_subscriptions import app, attach, events
from examples.managed_subscriptions.lab import Lab, local_lab
from queuecumber import Client


async def discover(lab: Lab, engine: AsyncEngine) -> None:
    """Compare event identity with business identity in the disposable lab."""
    async with engine.begin() as conn:
        await conn.execute(
            text(
                "create table public.provider_disks (region text, disk text, "
                "project text not null, primary key(region,disk))",
            ),
        )
        await conn.execute(
            text(
                "create table public.inventory "
                "(like public.provider_disks including all)",
            ),
        )
        await conn.execute(
            text(
                "insert into public.provider_disks values ('east','d-8','team-a')",
            ),
        )

    keys = ("first", "first", "second")
    expected = len(set(keys))
    for key in keys:
        await asyncio.to_thread(
            lab.publish,
            "east",
            {
                "type": "disk.discovered",
                "disk": "d-8",
                "project": "team-a",
                "event_id": key,
            },
        )

    # Observe the lab journal without keeping a transaction open between polls.
    async with asyncio.timeout(30):
        while True:
            async with engine.connect() as conn:
                counts = await conn.execute(
                    text(
                        "select count(*), count(*) filter (where status='SUCCEEDED') "
                        "from queuecumber.runs where workflow='disks.import'",
                    ),
                )
                if counts.one() == (expected, expected):
                    rows = await conn.scalar(
                        text("select count(*) from public.inventory"),
                    )
                    if rows != 1:
                        message = "Expected one inventory entry"
                        raise RuntimeError(message)
                    break
            await asyncio.sleep(0.1)
    print("east d-8 imported once from two distinct events")


async def run(lab: Lab) -> None:
    """Install both bindings while the worker is already running."""
    engine = create_async_engine(lab.dsn.replace("postgresql:", "postgresql+psycopg:"))
    client = Client(app, "cloud", "storage", engine, authorize=lab.authorize)
    try:
        for region in lab.ports:
            connection = lab.connection(region)
            placement = await client.subscriptions.validate(
                region,
                subscription=events,
                connection=connection,
            )
            if not placement.published:
                message = "Publish the subscription with the active build first"
                raise RuntimeError(message)
            # A starting worker may not have advertised free slots yet.
            change = await client.subscriptions.upsert(
                region,
                subscription=events,
                connection=connection,
                generation=1,
            )
            await client.subscriptions.wait_running(
                region,
                revision=change.revision,
                timeout=30,
            )
            print(f"{region} reader ready")

        await discover(lab, engine)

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
