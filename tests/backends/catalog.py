"""Small deterministic catalog for the shared backend scenarios."""

from queuecumber import App, WorkflowContext

app = App("cloud")


@app.workflow(name="echo")
async def echo(value: str) -> str:
    return value


@app.workflow(name="pause")
async def pause(ctx: WorkflowContext, value: str) -> str:
    await ctx.sleep(seconds=60)
    return value


@app.activity(name="external")
async def external(value: str) -> str:
    raise AssertionError("the review scenario supplies an uncertain outcome")


@app.workflow(name="review")
async def review(value: str) -> str:
    return await external(value)


@app.workflow(name="limited", concurrency_key=lambda value: value, concurrency_limit=1)
async def limited(value: str) -> str:
    return value
