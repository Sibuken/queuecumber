# Choose an execution pool

Choose a pool for each activity. The workflow itself is always asynchronous and runs in `workflow`. Auto means omitting `pool`. The SDK inspects the function declaration when you register it.

| Work | Function | `pool` | Example |
| --- | --- | --- | --- |
| Auto | `async def` | Defaults to `async_io` | Async SQLAlchemy |
| Auto | `def` | Defaults to `isolated` | Compute a packing plan |
| Asynchronous I/O | `async def` | `"async_io"` | [Redis](../integrations/redis.md) |
| Blocking I/O | `def` | `"blocking_io"` | Synchronous file or network client |
| CPU | `def` or `async def` | `"isolated"` | Search cutting patterns |

`"auto"`, `"io"` and `"cpu"` are not valid pool names. An async function doing a long calculation can still [block its event loop](monitoring.md). Prefer a synchronous function in `isolated` for CPU work.

## Combine a blocking read with a calculation

This module counts distinct labels in a small immutable manifest mounted on each worker. Only accept trusted file names. For a large manifest, pass an object key and return a compact result to keep the history small.

```python
from pathlib import Path

from queuecumber import App, WorkflowContext

app = App("cloud")


@app.activity(name="manifest.read.v1", pool="blocking_io", idempotent=True)
def read_labels(path: str) -> list[str]:
    return Path(path).read_text(encoding="utf-8").splitlines()


@app.activity(name="manifest.count.v1", pool="isolated", idempotent=True)
def count(labels: list[str]) -> int:
    return len(set(labels))


@app.workflow(name="manifest.v1")
async def manifest(ctx: WorkflowContext, path: str) -> int:
    return await count(await read_labels(path))
```

## See both pools in a real run

From the repository root with uv, Python 3.14 and Docker Compose, run the [steel cutting examples](https://github.com/Sibuken/queuecumber/tree/master/examples/workloads).

```bash
uv run --project examples --locked python -m examples.stack io
uv run --project examples --locked python -m examples.stack cpu
uv run --project examples --locked python -m examples.stack mixed
```

The async activity reads two warehouses. The isolated activity selects 7200 and 4800 mm to fill a 12000 mm bar. The mixed example checks the recorded pools in order. Change [process counts](../deployment/scaling.md) independently when reads and calculations have different bottlenecks.
