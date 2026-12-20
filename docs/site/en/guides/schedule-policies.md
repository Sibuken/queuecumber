# Missed and overlapping runs

Suppose an inventory check runs every minute. While the scheduler is offline, three runs fall due. Call them A, B and C in chronological order. The scheduler returns more than a second after C. It first selects scheduled times with `misfire` and then checks each one against `overlap`.

## Select the backlog

| `misfire` | Positions selected | Use for |
| --- | --- | --- |
| `SKIP` | None. The most recent position survives only if less than one second late. | A short-lived notification |
| `COALESCE` (default) | C | Refreshing a dashboard |
| `CATCH_UP` with `catch_up=2` | B, then C | Independent batches that can still be processed |

`catch_up` limits the number of most recent positions to 1–100 and defaults to 1. It does not reserve worker slots.

## What if a previous run is still open?

Assume the earlier run stays open throughout this scheduling pass and there is no previous pending position.

| `misfire` | `LATEST` (default) | `SKIP` | `PARALLEL` |
| --- | --- | --- | --- |
| `SKIP` | Nothing pending | Nothing starts | Nothing starts |
| `COALESCE` | Keep C pending | Drop C | Submit C |
| `CATCH_UP` (2) | Keep only C pending | Drop B and C | Submit B and C |

If the earlier run has finished, B can start immediately in the last row. C then encounters a busy schedule. With `LATEST` it waits, with `SKIP` it disappears, and with `PARALLEL` it can start as well. Other admission limits still apply. Parallel submissions do not guarantee simultaneous execution.

## Verify the policy

Use [the interval example](scheduling.md) in a disposable journal. Stop all workers for several intervals without pausing the schedule. Restart a compatible worker. Compare `merged`, `skipped` and `pending` with the submitted positions.

```sql
SELECT name, scheduled_at_utc, run_id
FROM queuecumber.schedule_slots
WHERE name = 'shop.stock'
ORDER BY scheduled_at_utc DESC
LIMIT 10;
```

A slot identifies a schedule and a UTC instant. A delayed run can read fresh inventory, even when its scheduled instant is in the past. For historical reports, keep the source data needed to reconstruct each period.
