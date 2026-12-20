# Move a carrier quote from Prefect to Queuecumber

[Examples](../README.md)

```sh
uv run --project examples --locked python -m examples.stack migrate
# GROUND / BOX-17
# GROUND / BOX-17
```

The launcher runs both implementations on local PostgreSQL databases. First read [job.py](job.py). The input, receipt and simulated read are shared. Compare [before.py](before.py) with [after.py](after.py).

| Prefect | Queuecumber |
| --- | --- |
| An async task calls the carrier. | An idempotent activity performs the same read. |
| A flow awaits the task. | A workflow receives WorkflowContext and awaits the activity. The worker registers both in [catalog.py](../catalog.py). |
| The caller awaits the flow. | The client starts a run with a stable request key. Save its ID to reconnect and retrieve the result. |

Keep clock reads, I/O and randomness inside activities so replay can use recorded results. The example disables Prefect caching and retries. A request key deduplicates starts within its retention window. It does not protect an external write repeated after a crash. Pass a stable operation ID to the external provider for that.

For a real cutover compare labels on read-only jobs, then route new orders to a single owner. Drain existing Prefect runs there. Keep their IDs for reconciliation and switch only new orders back if necessary. This exercise transfers code, without importing deployment settings, schedules or past histories. Never submit the same purchase to both systems.
