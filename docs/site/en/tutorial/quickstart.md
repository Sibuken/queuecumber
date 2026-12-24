# Try the Python SDK

Use Python 3.14 and uv. For a local calculation you only need the Python package. Create an empty directory, open it in a terminal and run these commands.

```bash
uv venv --python 3.14
uv pip install --only-binary=:all: 'queuecumber>=0.7.0'
.venv/bin/queuecumber --version
```

Save this as `label.py`.

```python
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
```

Run `.venv/bin/python label.py`. You should see `READY / BOX-17`. Change the order number and try again.

## What did you run?

`App` registers a typed handler. `activate` calls it once with an empty history. The result lives in this process. A workflow that waits or calls an activity can return a decision for a worker to process. This local call alone cannot advance it or recover it after a crash.

## Save progress in PostgreSQL

The [first durable workflow](first-workflow.md) starts PostgreSQL and a worker from a checkout using Docker Compose. The image includes the Rust executable and Python SDK. For a native installation, follow [Linux and systemd](../deployment/host.md).

If you connect from your own Python environment, [install the PostgreSQL extra](../backend/client.md) before importing the database client.
