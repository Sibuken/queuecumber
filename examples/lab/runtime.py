# SPDX-FileCopyrightText: Queuecumber contributors

"""Runtime acceptance application. All barriers are local to the test containers."""

import asyncio
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from tempfile import gettempdir
from typing import TYPE_CHECKING
from uuid import uuid4

from examples.settings import LabSettings
from queuecumber import ActivityContext, App, WorkflowContext
from queuecumber.settings import JournalSettings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

app = App("cloud")


@dataclass
class Services:
    """Hold process-local dependencies used by the runtime tests."""

    resource: str
    sessions: async_sessionmaker[AsyncSession]


def event(kind: str, resource: str, **fields: str) -> None:
    """Record a resource lifecycle event."""
    print(
        json.dumps(dict(event=kind, pid=os.getpid(), resource=resource, **fields)),
        flush=True,
    )


@app.lifespan(pool="async_io")
async def services() -> AsyncGenerator[Services]:
    """Open resources for one activity executor."""
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # noqa: PLC0415

    engine = create_async_engine(
        JournalSettings()
        .dsn.get_secret_value()
        .replace("postgresql:", "postgresql+psycopg:"),
        connect_args={"prepare_threshold": None},
        pool_size=2,
        pool_pre_ping=True,
        max_overflow=0,
    )
    resource = str(uuid4())
    try:
        event("open", resource)
        if LabSettings().fail_warm == "yes":
            msg = "initialization rejected"
            raise RuntimeError(msg)
        yield Services(resource, async_sessionmaker(engine))
    finally:
        await engine.dispose()
        event("close", resource)


@app.lifespan(pool="blocking_io")
@app.lifespan(pool="isolated")
async def dedicated() -> AsyncGenerator[str]:
    """Create resources for a dedicated executor."""
    resource = str(uuid4())
    event("open", resource)
    try:
        yield resource
    finally:
        event("close", resource)


@app.activity(name="cloud.short.v1")
async def short(ctx: ActivityContext[Services], value: str) -> str:
    """Exercise a short database operation and its failure modes."""
    from sqlalchemy import text  # noqa: PLC0415

    async with ctx.resources.sessions() as session:
        identity = session.info.setdefault("identity", str(uuid4()))
        if await session.scalar(text("select 1")) != 1:
            msg = "Database health check failed"
            raise RuntimeError(msg)
        event("call", ctx.resources.resource, session=identity, attempt=ctx.attempt_id)
    if value == "hang":
        time.sleep(60)  # noqa: ASYNC251 - Trigger the blocked-loop watchdog.
    if value.startswith("hold"):
        marker = Path(gettempdir()) / Path(value).name
        while True:
            if await asyncio.to_thread(marker.exists):
                break
            await asyncio.sleep(0.05)
    return value


@app.activity(name="cloud.cpu.v1")
def cpu(ctx: ActivityContext[str], value: str) -> str:
    """Occupy an isolated CPU slot for the requested duration."""
    event("cpu", ctx.resources, attempt=ctx.attempt_id)
    until = time.monotonic() + float(value)
    while time.monotonic() < until:
        pass
    return value


@app.activity(name="cloud.thread.v1", pool="blocking_io")
def blocking(ctx: ActivityContext[str], value: str) -> str:
    """Perform a blocking operation on a dedicated thread."""
    event("blocking", ctx.resources, attempt=ctx.attempt_id)
    time.sleep(0.1)
    return value


@app.activity(name="cloud.private.v1", pool="isolated")
async def private(value: str) -> str:
    """Return the value from an isolated executor."""
    return value


@app.workflow(name="cloud.work.v1")
async def work(ctx: WorkflowContext, value: str) -> str:
    """Dispatch work to the selected execution pool."""
    if value == "cpu":
        return await cpu("3")
    if value == "blocking":
        return await blocking(value)
    if value == "private":
        return await private(value)
    if value == "timer":
        await ctx.sleep(seconds=4)
    return await short(value)
