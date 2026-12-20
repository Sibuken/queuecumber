# Test the client with a backend

Use a test double when you want to check which workflow an HTTP handler submits or which tenant it reads. The `Backend` interface covers client commands and reads. For transaction boundaries and worker retries, use an [integration test with PostgreSQL](../guides/testing-postgres.md).

## Check the request and its scope

Save this as `test_client.py`. Install `pytest` alongside the base SDK and run `python -m pytest -q test_client.py`. The test records the start request and verifies that the subsequent status lookup belongs to the same namespace and tenant.

```python
import asyncio
from unittest.mock import create_autospec

from queuecumber import App, Client
from queuecumber.backends import Backend, RunKey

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

Implement these asynchronous methods when writing a reusable test backend. `RunKey` contains `namespace`, `tenant` and `run_id`. Apply all three fields to each scoped read.

| Method | Responsibility |
| --- | --- |
| `execute(operation, request, *, session=None)` | Apply one atomic command. Join a supplied transaction or explicitly reject it. |
| `workflow(key)` | Return the registered workflow name for `client.get_run`. |
| `result(key)` | Return the state and serialized result used by `status()` and `result()`. |
| `child_summary(key)` | Count child runs by status. |
| `failed_children(key)` | Return failed and timed-out child IDs so the client can check rerun permissions. |

Use `client.backend` to access the configured implementation. `client.engine` is available only when that implementation exposes an engine. A custom client backend does not change the worker's storage protocol.
