# Test the client with a backend

Use a test double when you want to check which workflow an HTTP handler submits or which tenant it reads. The `Backend` interface covers client commands and reads. For transaction boundaries and worker retries, use an [integration test with PostgreSQL](../guides/testing-postgres.md).

## Check the request and its scope

Save this as `test_client.py`. Install `pytest` alongside the base SDK and run `python -m pytest -q test_client.py`. The test records the start request and verifies that the subsequent status lookup belongs to the same namespace and tenant.

```python
import asyncio
from unittest.mock import create_autospec

from queuecumber import App, Backend, Client, RunKey

app = App("cloud")


@app.workflow(name="orders.check.v1")
async def check(order: str) -> str:
    return order


def test_order_scope():
    backend = create_autospec(Backend, instance=True)
    backend.execute.return_value = "run-17"
    backend.result.return_value = ("SUCCEEDED", "BOX-17")
    client = Client(app, "cloud", "shop", backend=backend)

    async def submit():
        run = await client.start(check, "BOX-17", idempotency_key="order-17")
        assert await run.status() == "SUCCEEDED"

    asyncio.run(submit())
    operation, request = backend.execute.await_args.args
    assert operation == "start"
    assert request["workflow"] == check.name
    assert request["key"] == "order-17"
    backend.result.assert_awaited_once_with(RunKey("cloud", "shop", "run-17"))
```

The returned ID and status come from the test double. The workflow body never runs. To check decisions against recorded history, use a [replay test](../guides/testing.md).

## Backend contract

`Backend` is a Python protocol. Implement its asynchronous methods without inheriting from a base class. `RunKey` contains `namespace`, `tenant` and `run_id`. Apply all three fields to each scoped read.

| Method | Responsibility |
| --- | --- |
| `execute(operation, request, *, session=None)` | Apply one atomic command. Join a supplied transaction or explicitly reject it. |
| `workflow(key)` | Return the registered workflow name for `client.get_run`. |
| `result(key)` | Return the state and serialized result used by `status()` and `result()`. |
| `child_summary(key)` | Count child runs by status. |
| `failed_children(key)` | Return failed and timed-out child IDs so the client can check rerun permissions. |

The `queuecumber.backend.ClientCommand` type lists every operation accepted by `execute`. Scope every command to the supplied namespace and tenant. Both `start` and `start_many` accept a caller-owned session.

| Command | Return value | Required behavior |
| --- | --- | --- |
| `start` | Run ID | Preserve the first ID across identical retries. Reject conflicts under an active key. |
| `start_many` | List of run IDs | Apply all `items` in one transaction. Preserve input order and check each start key. |
| `signal` | Sequence number | Deduplicate the signal ID and validate its schema. |
| `cancel` | Boolean | Request cancellation within the run's scope. |
| `resume` | Boolean | Check the compensation step, decision ID and expected revision. |
| `rerun` | New run ID | Keep the source history and honor the failed-child filter. |
| `schedule` | Boolean | Apply the validated schedule for this tenant. |
| `pause_schedule` | Boolean | Change future admission for the named schedule. |

Use `client.backend` to access the configured implementation. `client.engine` is available only when that implementation exposes an engine. A custom client backend does not change the worker's storage protocol.

### Optional workflow ID routing

Implement both methods of `queuecumber.routing.WorkflowRouting` to support [business addresses](../reference/client.md). Older adapters can omit them. Calling either new SDK method then raises `NotImplementedError`.

- `workflow_targets(request)` returns up to two `(run_id, workflow_name)` pairs within the supplied namespace, tenant and workflow ID. When `id` identifies an accepted signal, return only its original recipient for authorization.
- `route_signal(request)` must resolve the recipient again, check both `authorized_run` and `expected_run_id` when supplied, and atomically record the signal and receipt. Preserve the sequence on retries and reject schema or value conflicts. A separate lookup followed by a direct send leaves a race.

## Worker backend

The worker uses a separate Rust interface. `QUEUECUMBER_BACKEND=postgresql` selects the built-in adapter. An unknown value stops startup. A [Redis pool in an activity](../integrations/redis.md) is independent of the journal.

The `queuecumber-core` crate defines the storage contracts. The `queuecumber-postgres` crate implements them. The binary selects adapters in `crates/queuecumber/src/backend.rs`.

| Contract | Guarantee |
| --- | --- |
| `Journal` | Claim work atomically, fence stale attempts, renew leases and record each completion once. Scan after a subscription or reconnect because a wakeup can be lost. |
| `IntentSource` and `StartTarget` | Lease a committed request, start it with a stable key and acknowledge the same lease. The source and destination may use different databases. |
| `ReadModel` | Read a permitted view within the authorized cluster, namespace and tenant scope. |
| `ClusterCache` | Share the latest per-user snapshot and cluster sync time across API replicas. The gateway handles authentication. |
| `Management` | Read a consistent page and return the next position for the gateway to sign. Commit each command together with its receipt. |
| `Notifications` | Lease a delivery and record its outcome only for that attempt. |
| `Demand` | Refresh the observer lease and check for work that needs a worker. |
| `SubscriptionStore` (optional) | Advertise supported actions. Check the owner token and policy, record the action and confirm its receipt in one transaction. |
| `LogSink` | Save bounded log snapshots outside the workflow commit path. |

A new storage adapter must provide the same atomic operations and failure behavior. Test competing claims, lost replies, expired leases, reconnects and duplicate deliveries. An application transaction stays with its Python client. Use the [outbox](outbox.md) to cross database boundaries.

[Add a storage backend](add.md) shows how to replace the journal, run a worker without PostgreSQL and plan the Redis adapter.
