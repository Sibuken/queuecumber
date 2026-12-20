"""A transient failure and a safe retry of a read."""

import asyncio

from examples.application import app, client
from queuecumber import RetryPolicy, TemporaryFailure, WorkflowContext
from queuecumber.diagnostics import attempt_number


@app.activity(
    name="demo.lookup.v1",
    idempotent=True,
    retry=RetryPolicy(max_attempts=2, initial_delay_ms=250),
)
async def lookup(order: str) -> str:
    if attempt_number() == 1:
        raise TemporaryFailure()
    return f"{order} found on attempt {attempt_number()}"


@app.workflow(name="demo.retry.v1")
async def retry(ctx: WorkflowContext, order: str) -> str:
    return await lookup(order)


async def main() -> None:
    async with client() as sdk:
        handle = await sdk.start(retry, "BOX-17")
        print(await handle.result(timeout=15))


if __name__ == "__main__":
    asyncio.run(main())
