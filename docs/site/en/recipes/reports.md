# Schedule a report and request approval

Run the previous [file batch](files.md) as a weekday report. Save that module as `files.py`. In `reports.py` register this workflow on the same application. Set `QUEUECUMBER_APP=reports:app` for migration and worker startup.

```python
from files import app, batch

from queuecumber import WorkflowContext


@app.workflow(name="reports.review.v1", signals=(str,))
async def review(ctx: WorkflowContext, names: list[str]) -> str:
    counts = await batch(names)
    if -1 in counts:
        return "missing input"
    try:
        decision = await ctx.wait_signal(str, timeout=3600)
    except TimeoutError:
        return "expired"
    if decision != "approved":
        return "held"
    return "approved " + str(counts)


app.schedule(
    "warehouse.morning",
    review,
    ["a.csv"],
    tenant="shop",
    cron="0 9 * * 1-5",
    zone="Europe/Berlin",
    misfire="COALESCE",
    overlap="SKIP",
)
```

For a manual trial, start `review` with `["a.csv"]` and save its ID. From an authorized process call `await client.signal(run_id, "approved", signal_id="decision-17")`. With two data rows the result is `approved [2]`. A lost response can be retried with that same signal ID and payload. A late approver should read the current state first.

The schedule coalesces missed times and skips overlap with a still-open scheduled run. The manual trial is independent. For a real report, select immutable input versions in an activity, persist the document outside the journal and send its reference for review. Attach a [safe publication activity](../guides/recovery.md) after approval.
