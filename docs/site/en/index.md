# Queuecumber documentation

Queuecumber runs Python workflows that can resume after a crash. It fits applications that already use PostgreSQL. The database holds the queue, timers and execution history, so you can run workers without a separate message broker.

## Why Queuecumber

Imagine your API saves an order and crashes before it can send the order to the warehouse. With Queuecumber, you can **save the order and start its workflow in one [SQLAlchemy transaction](integrations/sqlalchemy.md)**. Once the transaction commits, a worker can find the order even if the API goes down. If orders and workflow history live in separate databases, use the [outbox](backend/outbox.md) to save the start request alongside the order.

If a worker stops after checking stock, another worker can [replay the history](concepts/execution.md) and reuse the recorded stock result. If the carrier may have accepted the shipment but the response was lost, Queuecumber can [pause for review](guides/recovery.md) before anyone submits it again.

Consider Celery or Taskiq for independent jobs over RabbitMQ, Prefect for caching results across runs, or Temporal for long workflows that need a fresh history through Continue-As-New. [Compare all five tools](concepts/comparison.md).

## Start with a shipping label

1. [Try the Python SDK](tutorial/quickstart.md) on your machine.
2. [Start a worker](tutorial/first-workflow.md), submit an order twice and check that both requests return the same run ID.
3. [Accept orders with FastAPI](integrations/fastapi.md) and follow a request through SQLAlchemy to the packing station.
4. [Prepare for production](deployment/production.md) and verify that the service recovers after a restart.

[Browse the examples](examples/index.md) to read the source, run a scenario and check the result. Start with a [local workflow](examples/hello.md) or follow an [order through FastAPI and SQLAlchemy](examples/orders.md).

[Build a warehouse service from scratch](tutorial/application.md) with FastAPI, PostgreSQL and a worker. Then try the [seven practical recipes](recipes/index.md).

## Find a guide

| I want to… | Start here |
| --- | --- |
| Understand what happens when a worker disappears | [Architecture](concepts/architecture.md) · [Replay](concepts/execution.md) · [Guarantees](concepts/guarantees.md) |
| Write a workflow | [Start a run](guides/start.md) · [Signals and batches](guides/coordination.md) |
| Test a workflow | [Replay in memory](guides/testing.md) · [Mock the backend](backend/contract.md) · [Integration tests with PostgreSQL](guides/testing-postgres.md) |
| Choose how work runs | [Auto, I/O and CPU](guides/pools.md) · [Schedules](guides/scheduling.md) · [Overlaps](guides/schedule-policies.md) |
| Configure the backend | [PostgreSQL client](backend/client.md) · [Database layouts](guides/databases.md) · [Refinery migrations](backend/migrations.md) · [Outbox](backend/outbox.md) |
| Connect an application | [FastAPI](integrations/fastapi.md) · [SQLAlchemy](integrations/sqlalchemy.md) · [Redis](integrations/redis.md) · [Prefect migration](integrations/prefect.md) |
| Deploy workers | [Linux](deployment/host.md) · [Docker Compose](deployment/compose.md) · [Kubernetes](deployment/kubernetes.md) |
| Change capacity safely | [Scaling](deployment/scaling.md) · [Graceful shutdown](deployment/shutdown.md) · [Upgrades](guides/deploy.md) |
| Set up observability | [Prometheus and Grafana](observability/metrics.md) · [Logs and OpenTelemetry](observability/traces.md) |
| Investigate a delay | [CLI](guides/cli.md) · [Metrics](guides/monitoring.md) · [Queue diagnostics](guides/queues.md) · [Troubleshooting](reference/troubleshooting.md) |
| Recover an order | [Inspect a run](guides/inspect.md) · [Retry safely](guides/recovery.md) · [Restore a database](guides/restore.md) |

## Reference

[Python SDK](reference/python.md) · [HTTP API](reference/http.md) · [Glossary](concepts/glossary.md) · [Configuration](reference/configuration.md) · [CLI commands](reference/cli.md) · [Examples](examples/index.md)

[Русская версия](../ru/index.md)
