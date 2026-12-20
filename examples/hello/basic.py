"""One local activation. No database or worker is needed."""

import asyncio

from queuecumber import App, WorkflowContext, activate

app = App("cloud")


@app.workflow(name="demo.label.v1")
async def label(ctx: WorkflowContext, order: str) -> str:
    return f"READY / {order}"


async def main() -> None:
    result = await activate(label, "BOX-17", [], "local")
    print(result["success"])


if __name__ == "__main__":
    asyncio.run(main())
