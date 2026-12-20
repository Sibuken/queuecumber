# Configuration

Configure the environment of each process. Keep database credentials in a secret store. The [tutorial](../tutorial/first-workflow.md) uses local credentials for an isolated database.

## Worker and migration

| Setting | Meaning |
| --- | --- |
| `QUEUECUMBER_APP` | Trusted import target such as `examples.labels:app`. Use the same target in the migrator, worker and management API |
| `QUEUECUMBER_LISTEN_DSN` | Direct PostgreSQL connection for migrations and session-based listening |
| `QUEUECUMBER_DSN` | Worker queries. May use a transaction pool |
| `QUEUECUMBER_OUTBOX_DSN` | Application database for outbox commands. The relay uses QUEUECUMBER_DSN for delivery. See [two databases](../guides/start.md) |
| `QUEUECUMBER_BUILD` | Immutable build ID. The initial local deployment uses `001` |
| `QUEUECUMBER_QUEUE` | Worker queue. Default `default` |
| `QUEUECUMBER_POOLS` | Process counts, for example `{"workflow":1,"async_io":2}` |
| `QUEUECUMBER_HTTP` | Internal probe address. Default `127.0.0.1:8080` |
| `QUEUECUMBER_TERMINATION_MS` | Shutdown budget after SIGTERM. Default 50000 ms |

A pool normally starts with one process. A zero pool count starts its first process on demand. Scaling the last container to zero requires an independent watcher. See [deploy and drain](../guides/deploy.md).

## Health checks

* `/startupz` confirms initial registration and warmup.
* `/livez` checks whether the supervisor is progressing.
* `/readyz` checks registration, database connectivity, required pools and drain status.
* `/metrics` exposes a local snapshot. Keep this port private.

## Management

`QC_AUTH` points to the identity database. `QUEUECUMBER_CLUSTERS` maps configured cluster names to a DSN environment variable and allowed permissions. A user's grant must also allow the operation. `QUEUECUMBER_UI_DIR` selects an installed panel. Keep the default local address `127.0.0.1:8170` private. For network access configure TLS, an authenticated reverse proxy and an exact origin.
