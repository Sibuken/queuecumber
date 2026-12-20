# Test a workflow before deploying it

Test the calculation, the workflow's decisions and the running service separately. A passing calculation cannot tell you whether an existing history will still replay.

Use the replay test below to check workflow decisions in memory. To check a transaction, a retry or the history written by a worker, [write an integration test with PostgreSQL](testing-postgres.md).

## Replay a saved result

Save this as `test_order.py`. Install `pytest` next to the SDK and run `python -m pytest -q test_order.py`. The test should pass even though the activity would raise if called.

```python
import asyncio

from queuecumber import App, activate

app = App("cloud")


@app.activity(name="orders.read.v1")
async def read(order: str) -> str:
    raise AssertionError("Unexpected provider call")


@app.workflow(name="orders.check.v1")
async def check(order: str) -> str:
    return await read(order)


def test_replay():
    history = [
        {"event": "WorkflowStarted", "input": "BOX-17"},
        {
            "event": "CommandRecorded",
            "handler": "orders.read.v1",
            "input": "BOX-17",
            "step_id": "s1",
        },
        {"event": "ActivitySucceeded", "value": "packed", "step_id": "s1"},
        {"event": "WorkflowSucceeded", "value": "packed"},
    ]
    result = asyncio.run(activate(check, "BOX-17", history, "test-run"))
    assert result == {"success": "packed"}
```

Change the argument to `read("BOX-18")` inside `check`. The recorded command no longer matches. Inspect `result["divergence"]` to locate the mismatch. Restore the original input. Use sanitized history fixtures from your own workflows to catch changes before a rollout.

## Verify the service boundary

From a repository checkout with Python 3.14 and Docker Compose, run `make test-tutorial` to submit the label twice. Then check [rollback in one database](../integrations/sqlalchemy.md) and [delivery across two databases](databases.md) in disposable environments.

For a retry test, run `uv run --project examples --locked python -m examples.stack retry`. Expect `BOX-17 found on attempt 2`. For a real provider, use a test account that can simulate accepting a request and losing the reply. Assert that only one receipt exists after [reconciliation](recovery.md).

In CI, run replay tests on every handler change. Give integration jobs separate databases and unique Compose project names. Test [handover](deploy.md) against open histories before promoting the image.

To verify the start request and tenant scope in isolation, [test the client with a backend](../backend/contract.md).
