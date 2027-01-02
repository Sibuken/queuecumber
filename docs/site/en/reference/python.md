# Python SDK

Import public names from `queuecumber`. Queuecumber 0.9.1 supports Python 3.14 and 3.15. See [Your first workflow](../tutorial/first-workflow.md) for a complete application.

[Client](client.md) · [Handlers and contexts](handlers.md) · [HTTP API](http.md)

## Client backend

Install `queuecumber[postgres]` for persistent execution. Pass an existing async engine to `Client(app, "cloud", "shop", engine)` or select the same backend explicitly. The application owns the pool and disposes it at shutdown.

```python
from queuecumber import Client
from queuecumber.postgres import Postgres

client = Client(app, "cloud", "shop", backend=Postgres(engine))
```

## Registration

| API | Contract |
| --- | --- |
| `App("cloud")` | Registry shared by the client, migrator and executors |
| `@app.workflow(name=...)` | An async function with one typed input and an optional first `WorkflowContext` parameter |
| `@app.activity(name=...)` | A typed function with optional first `ActivityContext` parameter. Supports async and synchronous functions |
| `@app.lifespan(pool=...)` | Async generator that creates resources for a process and releases them after the last call |
| `app.schedule(name, handler, value, tenant=..., interval=...)` | Recurring start. Choose exactly one of `at`, `cron` and `interval` |

Choose explicit, stable handler names. A function rename can change an implicit name. Declare input and output types. The codec validates exact scalar types, lists and dataclass fields.

## Client

Supply exactly one [client backend](../backend/client.md) through `engine` or `backend=`. For isolated tests, use the [Backend contract](../backend/contract.md). The authorisation callback receives namespace, tenant, action and target. Omitting it assumes a trusted caller.

| Await this call | Result |
| --- | --- |
| `client.start(handler, value, idempotency_key=key)` | A `RunHandle` with a stable `run_id` |
| `client.get_run(run_id)` | Handle to an existing run in scope |
| `client.find_runs_by_key(key, workflows=names)` | All retained matches for the requested workflow names |
| `client.get_run_keys(run_id)` | Retained request keys and their expiry |
| `client.get_run_details(run_id)` | Typed input, current state and recorded outcome without waiting |
| `client.list_workflow_runs(workflow_id)` | One page of open and closed runs at this address |
| `handle.status()` | Current state string |
| `handle.result(timeout=30)` | Typed result on success. A terminal failure raises `WorkflowFailed` |
| `client.signal(run_id, value, signal_id=key)` | Sequence number of the recorded signal |
| `client.cancel(run_id)` | Whether cancellation was accepted |
| `client.rerun(run_id, idempotency_key=key)` | Handle for a new run |

## Which clock is running?

All values below are seconds.

| Setting | Interval |
| --- | --- |
| `queue_timeout` | From eligibility to first activation |
| `workflow_timeout` | From first activation through waits and retries |
| `attempt_timeout` | One activity attempt |
| `heartbeat_timeout` | Maximum gap between activity progress reports |
| `request_ttl` | Retention of the client's request key |
| `handle.result(timeout=...)` | How long this client waits |

Use `await ctx.heartbeat()` inside an async activity or `ctx.heartbeat_sync()` in synchronous code. A worker's lease renewal and an activity's progress report serve different purposes.

For workflow operations see [signals and child workflows](../guides/coordination.md).

## Related guides

[Activity pools](../guides/pools.md) · [Lifespan and resources](../integrations/redis.md) · [Scheduling and pause](../guides/scheduling.md) · [Testing](../guides/testing.md)
