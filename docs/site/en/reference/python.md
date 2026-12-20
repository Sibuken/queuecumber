# Python SDK

Import public names from `queuecumber`. Use Python 3.14 and the dependencies from the repository. See [Your first workflow](../tutorial/first-workflow.md) for a complete application.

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

`Client(app, namespace, tenant_id, engine, authorize=...)` takes an async SQLAlchemy engine. The authorisation callback receives namespace, tenant, action and target. Omitting it assumes a trusted caller.

| Await this call | Result |
| --- | --- |
| `client.start(handler, value, idempotency_key=key)` | A `RunHandle` with a stable `run_id` |
| `client.get_run(run_id)` | Handle to an existing run in scope |
| `handle.status()` | Current state string |
| `handle.result(timeout=30)` | Typed result on success. A terminal failure raises `WorkflowFailed` |
| `client.signal(run_id, value, signal_id=key)` | Sequence number of the recorded signal |
| `client.cancel(run_id)` | Whether cancellation was accepted |
| `client.rerun(run_id, idempotency_key=key, reason=reason)` | Handle for a new run |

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
