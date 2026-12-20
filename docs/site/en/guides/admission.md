# Route work and protect shared resources

A warehouse imports orders in batches while support staff need fast stock checks. Decide which constraint applies before increasing replica count.

| Constraint | Control | Example |
| --- | --- | --- |
| Separate capacity | `queue` and `QUEUECUMBER_QUEUE` | Route imports to their own workers. |
| Importance within one queue and pool | `priority` | `high` for support, `normal` for orders, `low` for backfills |
| One customer dominates a priority class | `fairness_key` | Rotate between eligible accounts. |
| Maximum active workflows for a resource | `concurrency_key` and `concurrency_limit` | Admit two imports per warehouse across replicas. |
| Exclusive access across runs | `lock_key` with `WAIT` or `REJECT` | Serialize updates to one inventory file or reject conflicts. |

```python
from dataclasses import dataclass

from queuecumber import App, WorkflowContext

app = App("cloud")


@dataclass(frozen=True)
class Import:
    account: str
    warehouse: str
    resource: str


@app.workflow(
    name="stock.import.v1",
    queue="imports",
    priority="low",
    fairness_key=lambda job: job.account,
    concurrency_key=lambda job: job.warehouse,
    concurrency_limit=2,
    limit_name="warehouse-import",
    lock_key=lambda job: job.resource,
    lock_mode="WAIT",
)
async def import_stock(ctx: WorkflowContext, job: Import) -> str:
    await ctx.sleep(seconds=10)
    return job.resource
```

Register the catalog and start a worker with `QUEUECUMBER_QUEUE=imports`. Queue selection applies separately to workflows and activities. If a later activity uses `default`, leave a compatible worker there. Submit three different resources for the same warehouse. Two can hold quota while waiting on timers. A third waits for capacity. Submit another run for the same resource to see `LOCK`.

Selectors for limits, fairness and locks must be the input itself or a direct public field path. Compute composite keys before submission. Locks are shared across the namespace. Quotas use namespace, limit name and key. Include the tenant in each key when isolation is required. With `REJECT` an existing open holder causes a resource conflict at submission. With `WAIT` a run in review can keep later work waiting.

## Slow down producers when the queue grows

The scheduler rotates through eight high, three normal and one low position, skipping unavailable classes. This controls dispatch opportunities. Long tasks can still occupy all slots. Use separate queues for hard capacity isolation.

Compare [queue age by reason](queues.md) over multiple polls. When eligible age rises above your service target, reduce the import window or pause new batches upstream. Set a queue deadline for stale work. Return an overload response before accepting a new request only if the caller can retry with a stable key. Preserve accepted orders and drain the backlog gradually. For `RATE`, check the [provider budget](../recipes/sync.md) first.
