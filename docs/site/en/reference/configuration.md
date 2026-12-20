# Configuration

Configure the environment of each process. Keep database credentials in a secret store. The [tutorial](../tutorial/first-workflow.md) uses local credentials for an isolated database.

Python processes use role-specific Pydantic settings from `queuecumber.settings`. Names are case-sensitive. Export variables in the process environment. The SDK does not read a local `.env` file automatically. Restart long-running processes after changing configuration.

## Worker and migration

For connection URL formats and per-process credentials see [PostgreSQL client setup](../backend/client.md). The [journal migrator](../backend/migrations.md) uses the direct listener DSN. The outbox installer requires its own DSN.

| Setting | Meaning |
| --- | --- |
| `QUEUECUMBER_APP` | Trusted import target such as `examples.labels:app`. Use the same target in the migrator, worker and management API |
| `QUEUECUMBER_LISTEN_DSN` | Direct PostgreSQL connection for migrations and session-based listening |
| `QUEUECUMBER_DSN` | Worker queries. May use a transaction pool |
| `QUEUECUMBER_OUTBOX_DSN` | Application database for outbox commands. The relay uses QUEUECUMBER_DSN for delivery. See [two databases](../backend/outbox.md) |
| `QUEUECUMBER_BUILD` | Immutable build ID. The initial local deployment uses `001` |
| `QUEUECUMBER_QUEUE` | Worker queue. Default `default` |
| `QUEUECUMBER_POOLS` | Process counts, for example `{"workflow":1,"async_io":2}` |
| `QUEUECUMBER_HTTP` | Internal probe address. Default `127.0.0.1:8080` |
| `QUEUECUMBER_DRAIN_WARN_MS` | [Slow drain warning](../deployment/shutdown.md). Default 300000 ms |
| `QUEUECUMBER_TERMINATION_MS` | Shutdown budget after SIGTERM. Default 50000 ms |

A pool normally starts with one process. A zero pool count starts its first process on demand. Scaling the last container to zero requires an independent watcher. See [deploy and drain](../guides/deploy.md).

## Health checks

* `/startupz` confirms initial registration and warmup.
* `/livez` checks whether the supervisor is progressing.
* `/readyz` checks registration, database connectivity, required pools and drain status.
* `/metrics` exposes a local snapshot. Keep this port private.

## Observability

| Variable | Process | Purpose |
| --- | --- | --- |
| `QUEUECUMBER_HTTP` | Worker | Serves [Prometheus metrics](../observability/metrics.md) and probes on the same address |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Worker | Full OTLP/HTTP URL including the trace path. Unset disables trace export. |
| `QUEUECUMBER_TRACE_URL` | Management API | HTTPS template with `{id}` for the trace ID |
| `QUEUECUMBER_LOGS_URL` | Management API | HTTPS template with `{id}` for the attempt ID |

The URL templates add links to the run graph. Configure [log collection and trace export](../observability/traces.md) separately.

## Management

`QC_AUTH` points to the identity database. `QUEUECUMBER_CLUSTERS` maps configured cluster names to a DSN environment variable and allowed permissions. A user's grant must also allow the operation. `QUEUECUMBER_UI_DIR` selects an installed panel. Keep the default local address `127.0.0.1:8170` private. For network access configure TLS, an authenticated reverse proxy and an exact origin.
