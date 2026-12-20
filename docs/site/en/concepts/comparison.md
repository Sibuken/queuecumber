# Compare workflow engines and task queues

An order arrives through FastAPI. The worker must check stock, wait for approval and print a label. What happens if the worker stops after the printer accepts the job? Start with [Recovery and waiting](#recovery-and-waiting) for that case. For a recurring inventory check, see [Scheduling](#scheduling).

The tables cover self-hosted Python applications. **Yes** means the project provides the feature, including through its own optional packages and services. **No** means the project does not document a ready-made implementation for this use case. You may still be able to add it through application code or a third-party package. A task here includes an activity in Queuecumber or Temporal.

## Tasks and workflows

| Feature | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Synchronous Python tasks | **Yes** | **Yes** | **Yes** | **Yes** | **Yes** |
| Native `async def` tasks | **Yes** | **Yes** | **Yes** | No | **Yes** |
| Pass one step’s result to the next | **Yes** | **Yes** | **Yes** | **Yes** | **Yes** |
| Automatic retries on failure | **Yes** | **Yes** | **Yes** | **Yes** | **Yes** |
| Child workflow with its own run | **Yes** | **Yes** | **Yes** | No | No |
| Cache by task inputs across runs | No | **Yes** | No | No | No |

The [Queuecumber pools](../guides/pools.md), [Prefect tasks](https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run), [Temporal Python worker](https://github.com/temporalio/sdk-python) and [Taskiq worker](https://github.com/taskiq-python/taskiq) can execute coroutines directly. In Celery, `apply_async()` sends a message. The [standard worker pools](https://docs.celeryq.dev/en/stable/userguide/concurrency/) do not await an `async def` task.

For automatic retries, configure a [Queuecumber retry policy](../guides/recovery.md), [Prefect task retries](https://docs.prefect.io/v3/concepts/tasks), a [Temporal retry policy](https://docs.temporal.io/develop/python/activities/timeouts), [Celery autoretry](https://docs.celeryq.dev/en/stable/userguide/tasks.html) or [Taskiq retry middleware](https://taskiq-python.github.io/available-components/middlewares.html).

For a sequence of jobs, Celery has [Canvas chains](https://docs.celeryq.dev/en/stable/userguide/canvas.html) and Taskiq has [taskiq-pipelines](https://github.com/taskiq-python/taskiq-pipelines). To track each order as a separate workflow under a batch, see [Queuecumber child runs](../guides/coordination.md), [Prefect subflows](https://docs.prefect.io/v3/concepts/flows) and [Temporal Child Workflows](https://docs.temporal.io/child-workflows).

[Prefect caching](https://docs.prefect.io/v3/concepts/caching) can reuse a persisted result in another flow run with a matching cache key. For example, `TASK_SOURCE + INPUTS` takes the function source and arguments into account. Returning the same run for a duplicate start request is a separate [idempotency guarantee](guarantees.md).

## Recovery and waiting

| Feature | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Deterministic replay from event history | **Yes** | No | **Yes** | No | No |
| Durable sleep inside a workflow | **Yes** | No | **Yes** | No | No |
| Suspend a run for external input | **Yes** | **Yes** | **Yes** | No | No |
| Heartbeat timeout per activity attempt | **Yes** | No | **Yes** | No | No |
| Continue-As-New with the same workflow ID | No | No | **Yes** | No | No |
| Review queue for uncertain external writes | **Yes** | No | No | No | No |

A durable sleep releases the worker slot and lets another worker resume the same workflow after the timer fires. [Queuecumber](execution.md) and [Temporal](https://docs.temporal.io/encyclopedia/event-history) replay recorded decisions. For approval, use a [Queuecumber signal](../guides/coordination.md), a [Prefect suspension with input](https://docs.prefect.io/v3/advanced/interactive) or a [Temporal Signal](https://docs.temporal.io/develop/python/workflows/message-passing).

A heartbeat timeout measures the gap between progress reports from one attempt. See [Queuecumber timeouts](../reference/python.md) and [Temporal Activity timeouts](https://docs.temporal.io/develop/python/activities/timeouts). To bound the history of a long-running workflow, Temporal provides [Continue-As-New](https://docs.temporal.io/develop/python/workflows/continue-as-new).

If the printer may have accepted the job, check the receipt before retrying. Queuecumber can [hold the operation for review](../guides/recovery.md) in `NEEDS_REVIEW`. Replaying a workflow cannot tell you whether a printer produced a label.

## Scheduling

| Feature | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Cron and fixed intervals | **Yes** | **Yes** | **Yes** | **Yes** | **Yes** |
| Skip a start when a run is active | **Yes** | **Yes** | **Yes** | No | No |
| Recurrence rules (RRULE) | No | **Yes** | No | No | No |
| Sunrise and sunset by coordinates | No | No | No | **Yes** | No |

For a stock check that must never overlap, set [Queuecumber overlap](../guides/schedule-policies.md) to `SKIP` or use [Temporal’s Skip policy](https://docs.temporal.io/schedule). In Prefect, set the [deployment concurrency limit](https://docs.prefect.io/v3/concepts/deployments) to one with `CANCEL_NEW`. Prefect cancels the new run, and the limit applies to the whole deployment.

[Prefect schedules](https://docs.prefect.io/v3/concepts/schedules) accept RRULE for calendar exceptions. [Celery beat](https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html) supports solar events with the `solar` extra. [Taskiq Scheduler](https://taskiq-python.github.io/guide/scheduling-tasks.html) reads schedules from configured sources. For Celery and Taskiq, plan how to guard against overlapping jobs if the previous check runs late.

## Application integration and operations

| Feature | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Distributed execution without PostgreSQL | No | **Yes** | **Yes** | **Yes** | **Yes** |
| RabbitMQ as a task broker | No | No | No | **Yes** | **Yes** |
| FastAPI dependency injection in tasks | No | No | No | No | **Yes** |
| Start in the caller’s SQLAlchemy `AsyncSession` | **Yes** | No | No | No | No |
| PostgreSQL outbox with a delivery relay | **Yes** | No | No | No | No |
| Web UI maintained by the project | **Yes** | **Yes** | **Yes** | No | No |

[Queuecumber workers](architecture.md) use PostgreSQL for both the queue and execution history. [Prefect Server](https://docs.prefect.io/v3/how-to-guides/self-hosted/server-cli) can use SQLite for basic setups. [Temporal Server](https://docs.temporal.io/temporal-service/persistence) supports MySQL. Celery can use [PostgreSQL with PGMQ](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/pgmq.html) as a broker. Taskiq also lists a [third-party PostgreSQL broker](https://github.com/z22092/taskiq-postgresql).

Sharing a database does not guarantee a shared transaction. Queuecumber can [commit the order and its run in one transaction](../integrations/sqlalchemy.md). Across databases, the [outbox relay](../backend/outbox.md) delivers committed requests. Celery’s [Django commit hook](https://docs.celeryq.dev/en/stable/django/first-steps-with-django.html) publishes a message after commit. A crash between commit and publication can still leave an order without a task.

[Celery](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html) and [Taskiq](https://taskiq-python.github.io/available-components/brokers.html) can deliver tasks through RabbitMQ. [taskiq-fastapi](https://github.com/taskiq-python/taskiq-fastapi) resolves shared dependencies in the worker using `TaskiqDepends`. The original HTTP request stays in the API process. To submit an order from FastAPI to Queuecumber, see the [order endpoint](../integrations/fastapi.md).

For run inspection, see the [Queuecumber panel](../guides/inspect.md), [Prefect server UI](https://docs.prefect.io/v3/how-to-guides/self-hosted/server-cli) and [Temporal Web UI](https://docs.temporal.io/web-ui). Separate monitoring projects include [Flower for Celery](https://docs.celeryq.dev/en/stable/userguide/monitoring.html) and [Taskiq Dashboard](https://github.com/danfimov/taskiq-dashboard).
