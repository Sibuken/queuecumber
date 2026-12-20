# Process files in bounded batches

A supplier sends a directory of CSV files. Count the data rows per file and identify failures without repeating successful work. Mount the same read-only `/data` directory on all workers. Use immutable filenames and a trusted directory. Pass only the list of names in the workflow input.

```python
import csv
import re
from pathlib import Path

from queuecumber import ActivityContext, ActivityError, App, WorkflowContext

app = App("cloud")


@app.activity(name="files.rows.v1", pool="isolated", idempotent=True)
def count_rows(ctx: ActivityContext, name: str) -> int:
    if not re.fullmatch(r"[a-zA-Z0-9_-]+[.]csv", name):
        raise ActivityError("INVALID_NAME")
    path = Path("/data") / name
    if not path.is_file() or path.is_symlink():
        raise ActivityError("MISSING_FILE")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = csv.reader(stream)
        next(rows, None)
        count = 0
        for count, _ in enumerate(rows, 1):
            if count % 1000 == 0:
                ctx.heartbeat_sync()
    return count


@app.workflow(name="files.one.v1")
async def one(name: str) -> int:
    return await count_rows(name)


@app.workflow(name="files.batch.v1")
async def batch(ctx: WorkflowContext, names: list[str]) -> list[int]:
    rows = await ctx.gather(*(one(name) for name in names), concurrency=4)
    return [row.result if row.error is None else -1 for row in rows]
```

Create `a.csv` with a header and two rows. Submit `["a.csv", "missing.csv"]`. Expect `[2, -1]`. Read `await client.summary(run_id)` for progress by child status. A heartbeat reports liveness within a file. It does not expose a row counter. Use application storage for checkpoints.

Add the missing file, inspect failures and [rerun the failed children](../guides/coordination.md) with a new request key. Limit the list size as well as concurrency. A window of four caps concurrent children within this batch, while the actual CPU capacity depends on [isolated slots](../deployment/scaling.md).
