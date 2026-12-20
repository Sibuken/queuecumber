# Queuecumber documentation

Queuecumber runs Python workflows backed by PostgreSQL. A worker can pick up an order after a restart, wait for a decision or retry a lookup. PostgreSQL keeps the history between steps.

## Start with a shipping label

1. [Try the Python SDK](tutorial/quickstart.md) on your machine.
2. [Start a worker](tutorial/first-workflow.md), submit an order twice and check that both requests return the same run ID.
3. [Accept orders with FastAPI](integrations/fastapi.md) and follow a request through SQLAlchemy to the packing station.
4. [Prepare for production](deployment/production.md) and verify that the service recovers after a restart.

## Find a guide

| I want to… | Start here |
| --- | --- |
| Understand what happens when a worker disappears | [Architecture](concepts/architecture.md) · [Replay](concepts/execution.md) · [Guarantees](concepts/guarantees.md) |
| Write a workflow | [Start a run](guides/start.md) · [Signals and batches](guides/coordination.md) · [Test it](guides/testing.md) |
| Choose how work runs | [Auto, I/O and CPU](guides/pools.md) · [Schedules](guides/scheduling.md) · [Overlaps](guides/schedule-policies.md) |
| Configure the backend | [PostgreSQL client](backend/client.md) · [Database layouts](guides/databases.md) · [Alembic migrations](backend/migrations.md) · [Outbox](backend/outbox.md) |
| Connect an application | [FastAPI](integrations/fastapi.md) · [SQLAlchemy](integrations/sqlalchemy.md) · [Redis](integrations/redis.md) · [Prefect migration](integrations/prefect.md) |
| Deploy workers | [Linux](deployment/host.md) · [Docker Compose](deployment/compose.md) · [Kubernetes](deployment/kubernetes.md) |
| Change capacity safely | [Scaling](deployment/scaling.md) · [Graceful shutdown](deployment/shutdown.md) · [Upgrades](guides/deploy.md) |
| Set up observability | [Prometheus and Grafana](observability/metrics.md) · [Logs and OpenTelemetry](observability/traces.md) |
| Investigate a delay | [CLI](guides/cli.md) · [Metrics](guides/monitoring.md) · [Queue diagnostics](guides/queues.md) · [Troubleshooting](reference/troubleshooting.md) |
| Recover an order | [Inspect a run](guides/inspect.md) · [Retry safely](guides/recovery.md) · [Restore a database](guides/restore.md) |

## Reference

[Python SDK](reference/python.md) · [Configuration](reference/configuration.md) · [CLI commands](reference/cli.md) · [Runnable examples](https://github.com/Sibuken/queuecumber/tree/master/examples)

[Русская версия](../ru/index.md)
