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

## Recover an operation

Use SDK 0.9.1 with PostgreSQL [migration V19](../backend/migrations.md) or later.
All four methods accept an optional SQLAlchemy `AsyncSession` as `session=`.
Each read uses one SELECT in that transaction and sees uncommitted `start` and
`start_many` calls. The SDK places the SELECT inside a savepoint. If PostgreSQL
denies access, the SDK rolls back to that savepoint. Earlier writes and locks
remain in the outer transaction. The application controls the request lock,
commit, rollback and session lifetime. Without a session, each call opens its own
read transaction.

| Awaitable | Result |
| --- | --- |
| `find_runs_by_key(key, workflows=names)` | A tuple of all retained `RequestKey` matches ordered by workflow name. Pass an explicit nonempty collection of names, including retired handlers. |
| `get_run_keys(run_id)` | All retained request bindings, ordered by workflow and key. Deduplication can produce several aliases. None has priority. |
| `get_run_details(run_id)` | A `RunDetails` snapshot or `None` if absent in this scope. Never waits for completion. |
| `list_workflow_runs(workflow_id, limit=50, cursor=None)` | A `RunPage` with `runs` and `next_cursor`. Includes both open and closed runs. |

```python
async def recover(client, session, key):
    links = await client.find_runs_by_key(
        key,
        workflows={"create.v1", "create.v2", "refused"},
        session=session,
    )
    if len(links) != 1 or links[0].expired or not links[0].run_available:
        return "review", None
    run = await client.get_run_details(links[0].run_id, session=session)
    if run is None or run.input.state != "available":
        return "review", None
    return run.workflow, run.input.value
```

Lock the business key in the application transaction before recovery. Compare the
decoded owner, target and request fingerprint with the retry. A registered refusal
can settle the decision even while its compensation workflow is still queued.
For a batch, look up all keys of the original first run, verify the expected operation
and resolve each position in input order. Stop automatic compensation on ambiguity.

### Interpret a snapshot

Both summaries and details expose `run_id`, `workflow`, `workflow_id`, `status` and
`submitted_at`. Each of `details.input` and `details.result` is a `RecordedValue`.
Only read `.value` when `.state == ValueState.AVAILABLE`.

| State | Meaning |
| --- | --- |
| `available` | Decoded with the matching local registration. A successful JSON null has value `None`. |
| `pending` | Still open. Inspect status for review or cancellation. |
| `failed` | Closed without success. A failure, timeout or cancellation alone does not establish a business outcome. |
| `unavailable` | Successful run with no retained result. |
| `missing_schema` | The local catalog lacks the original registration. Identifiers and status remain readable. |
| `decode_error` | The stored value did not decode with that registration. No raw fallback is exposed. |

### Visibility and retention

Each `RequestKey` has `workflow`, `run_id`, `key`, `expires_at` (`None` for no deadline),
`expired` at statement time and `run_available`. Expired rows remain visible until
cleanup or key reuse. A retained binding with a deleted run has `run_available=False`.
Removing keys leaves runs searchable by UUID or address. History cleanup alone does
not erase the result column. Reads extend no deadlines. Internal subscription event
receipts are outside the client key space. A key is unique per namespace, tenant
and workflow name. An empty tuple means no retained match in that scope. Keep the
evidence for the whole retry window. If history may have expired, suspend automatic
submission and compensation until reconciliation.

Pages contain 1 to 100 requested items, newest registration first, then descending
UUID for ties. Use the returned cursor with the same namespace, tenant and address
until it is `None`. A mismatched cursor raises `ValueError`. Each page starts strictly
after the last position. Newer inserts appear on a fresh first page. Late commits
behind the cursor can appear on later pages. Use one `REPEATABLE READ` transaction
for a fixed snapshot. A cursor is a position and conveys no permissions.

### Authorize recovery

Use a trusted service with scoped `authorize`. Omitting the callback trusts the caller.
Every returned UUID requires `read`. All reads check `read_workflow` by name.
This includes `get_run`, `get_active_run` and `handle.status()`. Each result
read also requires `read_result`, including retries while `handle.result()`
waits. You can grant status access while withholding the result.

Key search checks `find_runs` and `read_keys` for
**every requested name**, even absent ones. Reverse lookup checks `lookup_keys` on
the UUID and `read_keys` on each name. Details require `read_input` and `read_result`
on the workflow. History requires `history` on the address and `read_workflow` on
each name on the page, including its lookahead. A refusal raises `PermissionError`
for the call. A journal failure raises `OperationReadError`. Never treat either as
a free key. The application owns recovery of a failed database transaction.
