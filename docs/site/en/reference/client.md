# Client and RunHandle

```text
Client(
    app, namespace, tenant_id, engine=None, *,
    backend=None, authorize=None, listen_dsn=None, listen=True
)
```

Choose one async SQLAlchemy `engine` or a [backend](../backend/client.md). Supplying both or neither raises `TypeError`. Keep the pool open while using handles. The client scopes operations to one namespace and tenant. `authorize(namespace, tenant, action, target)` is a synchronous callback. Returning false raises `PermissionError`. Omitting it trusts the caller.

With PostgreSQL, `result()` reads the journal immediately. Waiters share one dedicated `LISTEN` connection per backend and poll while it is unavailable. Call `await client.aclose()` before disposing of the engine to release the listener.

When using a transaction pooler, pass a direct `listen_dsn` for the same database or set `listen=False`. Set these options on `Client` when passing an engine, or on `Postgres` when supplying `backend=Postgres(...)`.

If PgBouncer runs in transaction mode with `max_prepared_statements=0`, disable automatic preparation in psycopg with `create_async_engine(url, connect_args={"prepare_threshold": None})`.

## Submit and reconnect

With the [label application](../tutorial/first-workflow.md) running, pass a connected engine to this function. Its return value is `READY / BOX-17`.

```python
from examples.labels import app, pack
from queuecumber import Client


async def print_label(engine) -> str:
    client = Client(app, "cloud", "shop", engine)
    try:
        handle = await client.start(
            pack, "box-17", workflow_id="box-17", idempotency_key="pack-box-17"
        )
        recovered = await client.get_run(handle.run_id)
        return await recovered.result(timeout=30)
    finally:
        await client.aclose()
```

```text
await client.start(
    workflow, request, *, workflow_id=None, idempotency_key=None,
    session=None, request_ttl=None
)
```

Returns a typed `RunHandle`. The workflow must belong to this app. The request must match the handler's declared type. Registration or type mistakes can raise `TypeError`. Encoded input larger than 4 MiB raises `ValueError`. Persist the returned `run_id`. A repeated request can return a previous run.

- `workflow_id` is a business reference. `idempotency_key` identifies this submission. Without an explicit key the client generates one for each call. `request_ttl` limits retention in seconds. See [key selection](../guides/keys.md).
- Pass an `AsyncSession` through `session` for a [shared transaction](../integrations/sqlalchemy.md). Commit before waiting for a worker.
- `client.start_request(workflow, request, *, workflow_id=None, idempotency_key=None, request_ttl=None)` is synchronous. It checks access and returns a dictionary without writing to storage. See [outbox](../backend/outbox.md).

## Read a run

| Awaitable | Result |
| --- | --- |
| `client.get_run(run_id)` | Handle with the output type from the local registry. Keep old handlers registered. |
| `handle.status()` | Current state string. See [run lifecycle](../concepts/lifecycle.md). |
| `handle.result(timeout=None)` | Wait for success, a terminal failure or a local timeout. Returns the decoded output on success. |
| `client.summary(run_id)` | Dictionary of child counts by status. See [file batch](../recipes/files.md). |

`FAILED`, `CANCELLED`, `TIMED_OUT` and `NON_DETERMINISTIC` raise `WorkflowFailed` from `result()`. A run under review may wait indefinitely. `TimeoutError` stops local waiting. The run can continue. A missing run can raise SQLAlchemy `NoResultFound` with PostgreSQL.

## Change a run or schedule

| Awaitable | Contract and example |
| --- | --- |
| `client.signal(run_id, value, *, signal_id)` | Returns the recorded sequence number. Use the same ID and typed value for a repeated [approval](../guides/coordination.md). |
| `client.cancel(run_id, *, timeout=None)` | Boolean acceptance of the [request](../guides/cancellation.md). A timeout in seconds bounds the call. Recheck status if the reply is lost. |
| `client.resume(run_id, *, step, revision, reason, decision)` | Boolean result for retrying a [stopped compensation](../guides/saga.md). Use the observed step, revision and a decision UUID. |
| `client.rerun(run_id, *, idempotency_key, reason, failed_only=False)` | Handle for a new run. With `failed_only=True` the client also checks rights for each failed child of a [compatible batch](../guides/coordination.md). |
| `client.schedule(name, workflow, value, **options)` | Boolean backend result. Choose one [schedule mode](../guides/scheduling.md). Invalid options can raise `ValueError`. |
| `client.pause_schedule(name, paused=True)` | Boolean backend result. Pass `False` to resume future starts. |
