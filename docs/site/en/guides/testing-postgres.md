# Write integration tests with PostgreSQL

Can a worker see a start request before the order transaction commits? If the client submits the order twice and the worker retries a lookup, how many workflows run? These tests answer both questions using a temporary PostgreSQL database, the Python SDK and a separate Queuecumber worker.

## 1. Run the tests

Use a checkout of the [repository](https://github.com/Sibuken/queuecumber) with Python 3.14, uv and Docker Compose v2 on Linux or macOS. Start Docker and run this command from the repository root.

```bash
uv run --locked --extra postgres python -m pytest -v docs/site/assets/testing/postgres.py
```

The first build compiles the worker. Expect two passing tests. No database URL is required. The fixture obtains the address of a new PostgreSQL container from Compose. The credentials in this example are for that container only.

To write your own test, put the three Python blocks below in one file named `test_orders.py` at the repository root. Replace the filename in the command above with `test_orders.py`.

## 2. Start a journal and a worker

The [Compose file](../examples/stack.md) defines the startup order. PostgreSQL must pass its health check before the migrator [installs the journal and registers the handlers](../backend/migrations.md). The worker starts after migration. The fixture waits for worker readiness and reads the randomly assigned port on the loopback interface.

{% code "/assets/testing/postgres.py#fixtures" lang="python" %}

The module shares one stack. Each test gets its own SQLAlchemy engine so pooled connections stay on the test's event loop. The engine is disposed after the test. The module fixture removes its Compose project and volumes even after an assertion fails.

## 3. Check what another connection can see

Pass the caller's `AsyncSession` to `client.start`. The client returns an ID before the transaction commits. Read the row through the session that created it and through a second connection, just as a worker would.

{% code "/assets/testing/postgres.py#rollback" lang="python" %}

The first assertion proves the insert happened. The next two check that the run stays invisible to the observer before and after rollback. Try omitting `session=session`. The client commits independently, so the observer sees the row and the test fails. Restore the argument before continuing.

## 4. Distinguish a duplicate request from a retry

The [lookup activity in retry.py](../examples/hello.md) raises `TemporaryFailure` on its first attempt. Submit the same order twice with one request key. Exit the transaction **before waiting for the result** so the worker can claim the committed work.

{% code "/assets/testing/postgres.py#retry" lang="python" %}

| Assertion | What it proves |
| --- | --- |
| Both handles have the same ID | The second submission resolves to the existing run. |
| The result reports attempt 2 | The worker executed the activity again. |
| One `WorkflowStarted` and one `RetryScheduled` | PostgreSQL recorded the retry inside the same run. |
| One `ActivitySucceeded`, then `WorkflowSucceeded` | The activity result and the final outcome reached the journal. |

Use a bounded `result(timeout=...)` instead of guessing when a worker will finish. The timeout limits the client's wait. The run can continue after that timeout.

## 5. Adapt the test to your application

- Register your workflow and activities in the application imported by both the migrator and the worker. Include the same code in the worker image. Import the matching application and workflow in your test.
- For an [order and a run in one database](../integrations/sqlalchemy.md), insert the order through the same session. After rollback, check both tables from the observer connection.
- For [separate databases](../backend/outbox.md), start the orders database and relay as well. Check the committed outbox entry first, then wait for its run ID and verify the result in the journal.
- Give each parallel test job its own Compose project. Use a fresh request key per test and filter SQL assertions by run ID. A rollback in the test process cannot undo a worker's commits.

Add `-s` to pytest to see the path to `compose.log`. The fixture saves service logs in pytest's temporary directory before removing the containers. If startup fails, check `journal` and `migrate` first. If the client times out, check `worker`. For a test using only a recorded history, see [Replay a saved result](testing.md).
