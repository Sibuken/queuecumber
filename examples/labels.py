# SPDX-FileCopyrightText: Queuecumber contributors

"""One order, one printable label. Run with examples/labels.compose.yaml."""

import asyncio

from queuecumber import App, WorkflowContext

app = App("cloud")


@app.activity(name="orders.label.v1", idempotent=True)
async def label(order: str) -> str:
    """Format a printable order label."""
    return f"READY / {order.upper()}"


@app.workflow(name="orders.pack.v1")
async def pack(ctx: WorkflowContext, order: str) -> str:
    """Prepare the order for dispatch."""
    await ctx.sleep(seconds=2)
    return await label(order)


async def main() -> None:
    """Run the example with its configured dependencies."""
    from sqlalchemy.ext.asyncio import create_async_engine  # noqa: PLC0415

    from queuecumber import Client  # noqa: PLC0415
    from queuecumber.settings import JournalSettings  # noqa: PLC0415

    dsn = (
        JournalSettings()
        .dsn.get_secret_value()
        .replace("postgresql:", "postgresql+psycopg:")
    )
    engine = create_async_engine(dsn)
    try:
        client = Client(app, "cloud", "shop", engine)
        try:
            handle = await client.start(pack, "box-17", idempotency_key="pack-box-17")
            print(handle.run_id)
            print(await handle.result(timeout=30))
        finally:
            await client.aclose()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
