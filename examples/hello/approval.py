# SPDX-FileCopyrightText: Queuecumber contributors

"""A workflow waits for an external decision without occupying an executor."""

import asyncio

from examples.application import app, client
from queuecumber import WorkflowContext


@app.workflow(name="demo.approve.v1", signals=(str,))
async def approve(ctx: WorkflowContext, order: str) -> str:
    """Wait for a decision on the submitted request."""
    try:
        decision = await ctx.wait_signal(str, timeout=60)
    except TimeoutError:
        return f"{order} expired"
    return f"{order} {decision}"


async def main() -> None:
    """Run the example with its configured dependencies."""
    async with client() as sdk:
        handle = await sdk.start(approve, "BOX-17")
        await sdk.signal(handle.run_id, "approved", signal_id="manager-1")
        print(await handle.result(timeout=15))


if __name__ == "__main__":
    asyncio.run(main())
