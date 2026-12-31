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

## Route a signal by workflow ID

Requires [journal migration V13](../backend/migrations.md). Use a stable business address at submission. A webhook can deliver a typed event using only this address and the provider's message ID. The [carrier example](../examples/hello.md) also retries after the workflow finishes.

```python
from examples.hello.tracking import Delivered, track

address = "carrier/PKG-17"
handle = await client.start(track, "PKG-17", workflow_id=address)
seq = await client.signal_by_workflow_id(
    workflow_id=address,
    value=Delivered("Sam"),
    signal_id="event-401",
)
```

To pin a message to an observed run, pass its ID as a guard. This example shows an alternative first delivery. Keep the same guard for retries.

```python
current = await client.get_active_run(workflow_id=address)
if current is not None:
    seq = await client.signal_by_workflow_id(
        workflow_id=address,
        value=Delivered("Sam"),
        signal_id="event-401",
        expected_run_id=current.run_id,
    )
```

Both calls use the client's namespace and tenant. The optional authorization callback receives `read` or `signal` and the concrete run ID, including on retries. Access denial raises `PermissionError`. Lookup returns a `RunHandle` for one open run or `None`. Every run without a closure timestamp counts toward ambiguity, including runs under review. Import the following exceptions from `queuecumber`.

| Exception | When it occurs |
| --- | --- |
| `ActiveRunNotFound` | No open recipient for a new signal. Retry if the start transaction or outbox relay is still pending. |
| `AmbiguousActiveRun` | Multiple open runs share the address. Both calls fail. A guard cannot select one of them. |
| `RunChanged` | The run changed during delivery or the guard differs from the original or current recipient. |
| `RunNotSignalable` | A new signal targets a run that is closing, stopped, under review or non-deterministic. |
| `SignalConflict` | A repeated message ID has a different schema or value. |

The returned integer is the sequence of the accepted signal. Acknowledge the external message after the call succeeds. The worker can consume it later, even if it had not reached `wait_signal` at commit time. A signal sent before the start commits needs a retry.

PostgreSQL checks the receipt for `(namespace, tenant, workflow_id, signal_id)` **before** finding a new recipient. An identical retry returns the original sequence even after completion or replacement. Receipts become eligible for cleanup once the run closes and `retention.receipt_ttl` has elapsed since acceptance (90 days by default). Keep this window at least as long as broker retries. After cleanup the same ID can reach another run. Use the same API on every attempt. Direct `signal(run_id, ...)` only deduplicates within that run.

A late **first** delivery without a guard goes to the current run. When a resource can be reused, include the operation ID in the address, for example `volume/123/operation/456`, or attach the original run ID when producing the event. Follow [two consecutive volume resizes](../examples/volume-events.md) to see both cases with a running worker.

For [batch submission](../guides/start.md), pass `workflow_ids` to `start_many` with one ID or `None` per input. The array follows input order and is independent of `idempotency_keys`. [Outbox.enqueue](../backend/outbox.md) accepts `workflow_id` for a separate business database.

## Change a run or schedule

| Awaitable | Contract and example |
| --- | --- |
| `client.signal(run_id, value, *, signal_id)` | Returns the recorded sequence number. Use the same ID and typed value for a repeated [approval](../guides/coordination.md). |
| `client.cancel(run_id, *, timeout=None)` | Boolean acceptance of the [request](../guides/cancellation.md). A timeout in seconds bounds the call. Recheck status if the reply is lost. |
| `client.resume(run_id, *, step, revision, decision)` | Boolean result for retrying a [stopped compensation](../guides/saga.md). Use the observed step, revision and a decision UUID. |
| `client.rerun(run_id, *, idempotency_key, failed_only=False)` | Handle for a new run. With `failed_only=True` the client also checks rights for each failed child of a [compatible batch](../guides/coordination.md). |
| `client.schedule(name, workflow, value, **options)` | Boolean backend result. Choose one [schedule mode](../guides/scheduling.md). Invalid options can raise `ValueError`. |
| `client.pause_schedule(name, paused=True)` | Boolean backend result. Pass `False` to resume future starts. |

Use [client.subscriptions](subscriptions.md) to manage RabbitMQ readers under an explicit authorization policy.
