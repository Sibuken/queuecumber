# Diagnose a growing queue

You see 200 commands in a queue. Should you add workers? First check how many commands are eligible for dispatch. If all of them are waiting for an API rate limit, adding workers will not help.

## Find the oldest group

Open **Infrastructure → Queues** or run the command below with `queues.read` for the `cloud` namespace. Replace `demo` with a configured cluster and supply a one-time login code on standard input.

```bash
queuecumber queue list --cluster demo --namespace cloud --token-stdin --json
```

The response groups commands in the `READY` state by queue, pool and reason. Here is one example group.

```json
{
  "items": [
    {
      "queue": "default",
      "pool": "async_io",
      "reason": "RATE",
      "depth": 200,
      "age_seconds": 0,
      "next_due_at": "2026-12-20T12:50:00Z"
    }
  ]
}
```

The group contains 200 commands. The oldest command's age in whole seconds starts at the later of its scheduled time and retry deadline. Until then, `age_seconds` stays at zero. The optional `next_due_at` gives the earliest finite future deadline. The scheduler checks admission again at that point. A free slot may become available later.

| Reason | Next check |
| --- | --- |
| `WAITING_SLOT` | Compare depth and age across two requests. Check the pool's free slots with `worker list`. |
| `SLEEPING_POOL` | Check for running executors or a wake-up mechanism for the queue. |
| `UNAVAILABLE_BUILD`, `UNKNOWN_ROUTE` | Compare the active build, route, version and handler catalog. |
| `DELAY`, `RATE`, `WINDOW` | Check scheduled dispatch, the rate policy or the execution window. |
| `LOCK`, `QUOTA` | Look for earlier runs targeting the same resource or runs holding quota reservations. Use `limit list` to check capacity. |

## Identify blockers

A database operator can run these queries from the repository root in separate psql sessions. Select the intended database using PostgreSQL connection settings. Results cover all namespaces and tenants in that database.

```bash
psql -X -v ON_ERROR_STOP=1 -f deploy/queue_waits.sql
psql -X -v ON_ERROR_STOP=1 -f deploy/queue_locks.sql
```

The first query lists runs ahead of `waiting_run` for a resource or holding a quota reservation. One waiting run can have several rows. If `holding_status` is `NEEDS_REVIEW`, [reconcile the external effect](recovery.md).

The second query lists PostgreSQL sessions waiting for locks that also touch the Queuecumber schema. Compare `waiting_pid`, `blocking_pid` and `wait_ms`. A row update often waits on a `transactionid` lock. The transaction may also touch other tables. A PID alone cannot identify a run or tell you whether it is safe to interrupt a transaction.

Both queries are read-only snapshots. For a wait that has already ended, [inspect the run history](inspect.md).
