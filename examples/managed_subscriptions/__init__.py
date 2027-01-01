# SPDX-FileCopyrightText: Queuecumber contributors

"""Import discovered disks and wait for attachment confirmations."""

from dataclasses import dataclass

from queuecumber import App, WorkflowContext
from queuecumber.expressions import (
    coalesce,
    concat,
    if_else,
    msg,
    parse_json,
    required_text,
    source,
)
from queuecumber.subscriptions import RabbitMQ


@dataclass
class DiskReady:
    """The provider-independent signal stored in the workflow journal."""

    disk: str
    state: str


app = App("cloud")


@app.workflow(name="disks.attach", signals=(DiskReady,))
async def attach(ctx: WorkflowContext, disk: str) -> str:
    """Wait for the provider's confirmation before attaching a disk."""
    update = await ctx.wait_signal(DiskReady)
    if update.disk != disk or update.state != "ready":
        message = "unexpected disk confirmation"
        raise ValueError(message)
    return f"{disk} attached"


@dataclass(frozen=True)
class Discovery:
    """Identify a disk without trusting a notification about its state."""

    region: str
    project: str
    disk: str


@app.activity(name="disks.reconcile", idempotent=True)
async def reconcile(item: Discovery) -> str:
    """Verify ownership at the provider before changing the local inventory."""
    from psycopg import AsyncConnection  # noqa: PLC0415

    from queuecumber.settings import cluster_dsn  # noqa: PLC0415

    dsn = cluster_dsn("DEMO_INVENTORY_DSN").get_secret_value()
    async with await AsyncConnection.connect(dsn) as db:
        # The lab uses a table in place of a read-only provider API.
        provider = await db.execute(
            "select project from public.provider_disks where region=%s and disk=%s",
            (item.region, item.disk),
        )
        if await provider.fetchone() != (item.project,):
            message = "Unknown disk or project mismatch"
            raise ValueError(message)
        await db.execute(
            "insert into public.inventory(region, disk, project) values (%s,%s,%s) "
            "on conflict (region, disk) do nothing",
            (item.region, item.disk, item.project),
        )
    return item.disk


@app.workflow(name="disks.import")
async def import_disk(_ctx: WorkflowContext, item: Discovery) -> str:
    """Reconcile a provider-created disk even when no attachment run exists."""
    return await reconcile(item)


events = app.subscription(
    "disks",
    "2",
    RabbitMQ("disk.events"),
    on_invalid="reject",
)

# East sends a JSON object. West wraps the event in a JSON string.
event = if_else(msg.body["message"].exists(), parse_json(msg.body["message"]), msg.body)
disk_id = coalesce(event["disk"], event["volume"])
events.when(event["type"] == "disk.ready").signal(
    DiskReady,
    workflow_id=concat("disk/", source.id, "/", disk_id),
    expected_run_id=event["operation"],
    signal_id=event["event_id"],
    payload={"disk": disk_id, "state": event["state"].lower()},
)
events.when(event["type"] == "disk.discovered").start(
    import_disk,
    event_id=required_text(event["event_id"]),
    input={
        "region": source.id,
        "project": required_text(event["project"]),
        "disk": required_text(disk_id),
    },
)
