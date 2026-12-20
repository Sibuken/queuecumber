"""Runtime acceptance application. All barriers are local to the test containers."""

import asyncio
import json
import os
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from examples.settings import LabSettings
from queuecumber import ActivityContext, App, WorkflowContext
from queuecumber.settings import JournalSettings

app = App("cloud")


@dataclass
class Services:
    resource: str
    sessions: async_sessionmaker[AsyncSession]


def event(kind: str, resource: str, **fields: str) -> None:
    print(
        json.dumps(dict(event=kind, pid=os.getpid(), resource=resource, **fields)),
        flush=True,
    )


@app.lifespan(pool="async_io")
async def services() -> AsyncGenerator[Services]:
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
            raise RuntimeError("initialization rejected")
        yield Services(resource, async_sessionmaker(engine))
    finally:
        await engine.dispose()
        event("close", resource)


@app.lifespan(pool="blocking_io")
@app.lifespan(pool="isolated")
async def dedicated() -> AsyncGenerator[str]:
    resource = str(uuid4())
    event("open", resource)
    try:
        yield resource
    finally:
        event("close", resource)


@app.activity(name="cloud.short.v1")
async def short(ctx: ActivityContext[Services], value: str) -> str:
    async with ctx.resources.sessions() as session:
        identity = session.info.setdefault("identity", str(uuid4()))
        assert await session.scalar(text("select 1")) == 1
        event("call", ctx.resources.resource, session=identity, attempt=ctx.attempt_id)
    if value == "hang":
        time.sleep(60)
    if value.startswith("hold"):
        while not Path("/tmp/" + value).exists():
            await asyncio.sleep(0.05)
    return value


@app.activity(name="cloud.cpu.v1")
def cpu(ctx: ActivityContext[str], value: str) -> str:
    event("cpu", ctx.resources, attempt=ctx.attempt_id)
    until = time.monotonic() + float(value)
    while time.monotonic() < until:
        pass
    return value


@app.activity(name="cloud.thread.v1", pool="blocking_io")
def blocking(ctx: ActivityContext[str], value: str) -> str:
    event("blocking", ctx.resources, attempt=ctx.attempt_id)
    time.sleep(0.1)
    return value


@app.activity(name="cloud.private.v1", pool="isolated")
async def private(value: str) -> str:
    return value


@app.workflow(name="cloud.work.v1")
async def work(ctx: WorkflowContext, value: str) -> str:
    if value == "cpu":
        return await cpu("3")
    if value == "blocking":
        return await blocking(value)
    if value == "private":
        return await private(value)
    if value == "timer":
        await ctx.sleep(seconds=4)
    return await short(value)
