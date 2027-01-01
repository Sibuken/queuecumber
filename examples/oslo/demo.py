# SPDX-FileCopyrightText: Queuecumber contributors
# ruff: noqa: T201 - Show each verified step in the command-line demo.

"""Register installations, route Nova notifications, rotate a password and detach."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from examples.managed_subscriptions.lab import local_services
from examples.oslo import QUEUE, WORKFLOW, Creation, app, events, wait_for_create
from examples.oslo.brokers import DLQ, TENANT, Installation
from examples.oslo.fixtures import MESSAGE, NEXT_VM, VM, next_create, sample
from examples.oslo.runtime import workers
from queuecumber import Client
from queuecumber.subscriptions import ReaderFailed

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from sqlalchemy.ext.asyncio import AsyncEngine

    from queuecumber import RunHandle
    from queuecumber.subscriptions import MutationResult


class DemoError(RuntimeError):
    """A local verification failure with a message safe for the console."""


def progress(message: str) -> None:
    """Show verified steps immediately, even when output is redirected."""
    print(message, flush=True)


def authorize_sites(
    sites: tuple[Installation, ...],
) -> Callable[[str, str, str, str], bool]:
    """Authorize this single-tenant demo service and its pre-approved endpoints."""
    allowed = {site.name for site in sites}
    connections = {
        site.connection(version).authorization_target(site.name)
        for site in sites
        for version in site.versions
    }

    def authorize(namespace: str, tenant: str, action: str, target: str) -> bool:
        if (namespace, tenant) != ("cloud", TENANT):
            return False
        if action in ("start", "subscriptions.signal"):
            return target == WORKFLOW
        if action == "subscriptions.definition":
            return target == f"{events.name}@{events.version}"
        if action == "subscriptions.connection":
            return target in connections
        if action in (
            "subscriptions.get",
            "subscriptions.upsert",
            "subscriptions.remove",
        ):
            return target in allowed
        return action == "read"

    return authorize


async def wait_workers(engine: AsyncEngine) -> None:
    """Wait for both worker roles before registering the first installation."""
    ready = text("""
        select count(*) = 2 and count(c.session_id) = 1
               and bool_and(c.role = 'subscriptions')
          from queuecumber.worker_sessions w
          left join queuecumber.subscription_capabilities c on c.session_id = w.id
         where w.active and w.ready and w.mode = 'SERVING'
           and w.expires_at > clock_timestamp()
    """)
    async with asyncio.timeout(30):
        while True:
            async with engine.connect() as conn:
                if await conn.scalar(ready):
                    return
            await asyncio.sleep(0.25)


async def wait_reconnecting(client: Client, change: MutationResult) -> None:
    """Observe the outage before testing a second installation."""
    async with asyncio.timeout(45):
        while True:
            status = await client.subscriptions.get(change.id)
            if status.state == "FAILED":
                raise ReaderFailed(status.error_kind)
            if status.revision == change.revision and status.state == "RECONNECTING":
                return
            await asyncio.sleep(0.25)


async def attach(client: Client, site: Installation) -> str:
    """Add an installation while both workers are already running."""
    api = client.subscriptions
    conn = site.connection(1)
    first = await api.upsert(
        site.name,
        subscription=events,
        connection=conn,
        generation=1,
    )
    before = await api.wait_running(site.name, revision=first.revision, timeout=45)
    channel = await site.consumer()
    again = await api.upsert(
        site.name,
        subscription=events,
        connection=conn,
        generation=1,
    )
    after = await api.get(site.name)
    if (
        not first.changed
        or again.changed
        or again.revision != first.revision
        or before.epoch != after.epoch
        or before.connected_at != after.connected_at
        or channel != await site.consumer()
    ):
        message = f"{site.name} changed on an identical upsert"
        raise DemoError(message)
    progress(
        f"{site.name} running, repeated registration kept revision {again.revision}",
    )
    return channel


async def start(
    client: Client,
    site: Installation,
    vm: str,
    project: str,
) -> RunHandle[str]:
    """Start the creation before publishing any provider event."""
    request = Creation(site.name, vm, project)
    return await client.start(
        wait_for_create,
        request,
        workflow_id=request.address,
        idempotency_key=f"{request.address}/create",
    )


async def completed(handle: RunHandle[str]) -> str:
    """Validate the business result in addition to the worker's identity checks."""
    state = await handle.result(timeout=30)
    if state != "active":
        message = "Unexpected VM state"
        raise DemoError(message)
    return state


async def verify_receipts(engine: AsyncEngine, east: str, west: str) -> None:
    """Read the isolated journal after the retry, without writing any signals."""
    async with engine.connect() as conn:
        result = await conn.execute(
            text("""
            select s.run_id::text, s.signal_id, s.payload->>'installation_id',
                   r.signal_id is not null and s.consumed is not null
              from queuecumber.signals s
              left join queuecumber.signal_receipts r using (run_id, signal_id)
             order by s.signal_id
        """),
        )
        if result.all() != [
            (east, f'["east","{MESSAGE}"]', "east", True),
            (west, f'["west","{MESSAGE}"]', "west", True),
        ]:
            message = "Expected one consumed signal and matching receipt per VM"
            raise DemoError(message)


async def first_creations(
    client: Client,
    engine: AsyncEngine,
    east: Installation,
    west: Installation,
) -> None:
    """Reuse both IDs across installations to check isolation."""
    east_run = await start(client, east, VM, "1" * 32)
    west_run = await start(client, west, VM, "2" * 32)
    original = sample("versioned-v2")
    await asyncio.to_thread(east.publish, original)
    await asyncio.to_thread(west.publish, sample("legacy"))
    progress(
        f"east VM {await completed(east_run)}, west VM {await completed(west_run)}",
    )

    await east.consumer(acknowledgements=1)
    await asyncio.to_thread(east.publish, original)
    await east.consumer(acknowledgements=2)
    await asyncio.to_thread(east.publish, sample("unrelated"))
    await east.consumer(acknowledgements=3)
    await verify_receipts(engine, east_run.run_id, west_run.run_id)
    progress("Duplicate acknowledged, unrelated event ignored, one signal per VM")
    await asyncio.to_thread(east.publish, sample("broken-v2"))
    await east.wait_queue(DLQ, lambda q: q.get("messages_ready") == 1)
    progress("Malformed envelope reached the dead-letter queue")


async def rotate(
    client: Client,
    east: Installation,
    west: Installation,
    west_channel: str,
) -> None:
    """Hold east offline long enough to prove west can still finish a workflow."""
    east_run = await start(client, east, NEXT_VM, "1" * 32)
    west_run = await start(client, west, NEXT_VM, "2" * 32)
    await asyncio.to_thread(east.issue_password, 2)
    await asyncio.to_thread(east.broker_app, "stop_app")
    try:
        change = await client.subscriptions.upsert(
            east.name,
            subscription=events,
            connection=east.connection(2),
            generation=2,
        )
        if not change.changed:
            message = "The new secret version was not applied"
            raise DemoError(message)
        await wait_reconnecting(client, change)
        await asyncio.to_thread(west.publish, next_create(versioned=False))
        progress(f"west VM {await completed(west_run)} while east reconnects")
    finally:
        await asyncio.to_thread(east.broker_app, "start_app")

    await client.subscriptions.wait_running(
        east.name,
        revision=change.revision,
        timeout=45,
    )
    await asyncio.to_thread(east.publish, next_create(versioned=True))
    progress(f"east VM {await completed(east_run)} with secret version 2")
    await east.consumer(acknowledgements=1)
    await client.subscriptions.remove(east.name, generation=3)
    await east.wait_queue(
        QUEUE,
        lambda q: q.get("consumers") == 0 and not q.get("consumer_details"),
    )
    if await west.consumer(acknowledgements=2) != west_channel:
        message = "Rotating east replaced the west consumer"
        raise DemoError(message)
    progress("east detached, queue preserved, west consumer unchanged")


@asynccontextmanager
async def session(
    sites: tuple[Installation, ...],
) -> AsyncGenerator[tuple[Client, AsyncEngine]]:
    """Open the demo's single trusted scope after both workers register."""
    engine = create_async_engine(
        sites[0].lab.dsn.replace("postgresql:", "postgresql+psycopg:"),
        connect_args={"connect_timeout": 5, "options": "-c statement_timeout=5000"},
        hide_parameters=True,
    )
    client = Client(app, "cloud", TENANT, engine, authorize=authorize_sites(sites))
    try:
        await wait_workers(engine)
        yield client, engine
    finally:
        await client.aclose()
        await engine.dispose()


async def run(sites: tuple[Installation, Installation]) -> None:
    """Manage two installations with a single SDK client."""
    east, west = sites
    async with asyncio.timeout(240), session(sites) as (client, engine):
        await attach(client, east)
        west_channel = await attach(client, west)
        await first_creations(client, engine, east, west)
        await rotate(client, east, west, west_channel)


def main() -> None:
    """Report a safe failure after the temporary services have been removed."""
    try:
        _local_demo()
    except Exception as exc:  # noqa: BLE001 - Redact at the CLI boundary.
        # External exceptions can echo connection strings, SQL or a full message.
        detail = (
            str(exc)
            if isinstance(exc, (DemoError, ReaderFailed))
            else type(exc).__name__
        )
        message = f"Oslo demo failed ({detail})"
        raise SystemExit(message) from None


def _local_demo() -> None:
    with (
        local_services(Path(__file__).with_name("compose.yaml"), profile="oslo") as lab,
        TemporaryDirectory() as work,
    ):
        folder = Path(work)
        sites = (
            Installation(
                lab,
                folder,
                "east",
                "nova-east",
                "versioned_notifications.info",
                versions=(1, 2),
            ),
            Installation(lab, folder, "west", "nova-west", "notifications.info"),
        )
        for site in sites:
            site.provision()
        with workers(folder, lab.dsn, sites):
            asyncio.run(run(sites))
