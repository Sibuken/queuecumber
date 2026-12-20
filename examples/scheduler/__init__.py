"""Small catalog for route, quota and shared API budget checks."""

from dataclasses import dataclass

from queuecumber import (
    ActivityContext,
    App,
    RetryPolicy,
    UnknownEffect,
    WorkflowContext,
)

app = App("cloud")
app.rate_policy("nova", rate=10, burst=3)


@dataclass(frozen=True)
class Request:
    project: str
    disk: str


@app.workflow(name="gpu", queue="gpu", version="2")
async def gpu(x: str) -> str:
    return x


@app.workflow(name="high", priority="high")
async def high(x: str) -> str:
    return x


@app.workflow(name="normal", fairness_key=lambda x: x)
async def normal(x: str) -> str:
    return x


@app.workflow(name="low", priority="low")
async def low(x: str) -> str:
    return x


@app.workflow(name="reject", lock_key=lambda x: x.disk)
async def reject(x: Request) -> str:
    return x.disk


@app.workflow(name="wait", lock_key=lambda x: x.disk, lock_mode="WAIT")
async def wait(x: Request) -> str:
    return x.disk


@app.activity(name="make_disk")
async def make_disk(x: Request) -> str:
    if x.disk == "review":
        raise UnknownEffect()
    return x.disk


@app.workflow(
    name="vm",
    concurrency_key=lambda x: x.project,
    concurrency_limit=10,
    limit_name="vm",
)
async def vm(x: Request) -> str:
    return await make_disk(x)


@app.workflow(name="batch")
async def batch(ctx: WorkflowContext, x: list[Request]) -> int:
    return len(await ctx.gather(*(vm(v) for v in x), concurrency=6))


@app.activity(
    name="call",
    retry=RetryPolicy(max_attempts=2),
    rate_policy="nova",
    rate_key=lambda x: x,
    attempt_timeout=15,
)
async def call(ctx: ActivityContext, x: str) -> str:
    for _ in range(2):
        async with ctx.rate_limit("nova", key=x):
            pass
    return x


@app.activity(
    name="sync_call", rate_policy="nova", rate_key=lambda x: x, attempt_timeout=15
)
def sync_call(ctx: ActivityContext, x: str) -> str:
    with ctx.rate_limit_sync("nova", key=x):
        return x


@app.workflow(name="limited")
async def limited(x: str) -> str:
    return await sync_call(await call(x))


app.schedule("hourly", normal, "code", tenant="t", interval=3600)


@app.activity(name="guarded", attempt_timeout=30)
async def guarded(ctx: ActivityContext, x: str) -> str:
    import asyncio
    from pathlib import Path

    from examples.lab.fakecloud import open_cloud

    Path("/tmp/at-permit").touch()
    while not Path("/tmp/request").exists():
        await asyncio.sleep(0.02)
    async with ctx.rate_limit("nova", key=x):
        async with open_cloud() as cloud:
            return await cloud.create_snapshot(x, ctx.effect_id)


@app.workflow(name="guard")
async def guard(x: str) -> str:
    return await guarded(x)
