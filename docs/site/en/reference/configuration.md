# Configuration

Configure the environment of each process. Keep database credentials in a secret store. The [tutorial](../tutorial/first-workflow.md) uses local credentials for an isolated database.

Python processes use role-specific settings from `queuecumber.settings`. Names are case-sensitive. Export variables in the process environment. The SDK does not read a local `.env` file automatically. Restart long-running processes after changing configuration.

## Worker and migration

For connection URL formats and per-process credentials see [PostgreSQL client setup](../backend/client.md). The [journal migrator](../backend/migrations.md) uses the direct listener DSN. The outbox installer requires its own DSN.

| Setting | Meaning |
| --- | --- |
| `QUEUECUMBER_APP` | Trusted import target such as `examples.labels:app`. Use the same target in the migrator, worker and management API |
| `QUEUECUMBER_LISTEN_DSN` | Direct PostgreSQL connection for migrations and session-based listening |
| `QUEUECUMBER_BACKEND` | Worker, management service, relay target and observer. Defaults to `postgresql`, the only supported journal |
| `QUEUECUMBER_DB_POOL_SIZE` | Maximum worker query connections per replica, including one reserved for scheduling and one for lease renewals. Default 8, range 3–128 |
| `QUEUECUMBER_RELAY_CONCURRENCY` | Concurrent deliveries per relay process. Default 1, range 1–32 |
| `QUEUECUMBER_DSN` | Worker queries. May use a transaction pool |
| `QUEUECUMBER_OUTBOX_BACKEND` | Outbox source for migration, status and relay. Defaults to `postgresql` independently of the journal. |
| `QUEUECUMBER_OUTBOX_DSN` | Application database for outbox commands. The relay uses QUEUECUMBER_DSN for delivery. See [two databases](../backend/outbox.md) |
| `QUEUECUMBER_BUILD` | Immutable build ID. The initial local deployment uses `001` |
| `QUEUECUMBER_QUEUE` | Worker queue. Default `default` |
| `QUEUECUMBER_POOLS` | Defaults to [automatic sizing](../deployment/scaling.md) (`auto`). Use `{}` for one process per pool or JSON such as `{"workflow":1,"async_io":"auto"}` |
| `QUEUECUMBER_MALLOC_TRIM` | Set to `1` to collect garbage and return free memory to glibc after the executor becomes idle. Disabled by default, including with `PYTHONMALLOC=malloc` |
| `QUEUECUMBER_MALLOC_TRIM_DELAY_S` | Idle time before trimming in seconds. Default 1.5. New work cancels the pending trim |
| `QUEUECUMBER_CPU_LIMIT` | Per-worker CPU budget for planning in cores, for example `1.5` |
| `QUEUECUMBER_MEMORY_LIMIT` | Per-worker memory budget for planning, for example `768MiB` or `2GiB`. Bare integers are MiB |
| `QUEUECUMBER_HTTP` | Internal probe address. Default `127.0.0.1:8080` |
| `QUEUECUMBER_DRAIN_WARN_MS` | [Slow drain warning](../deployment/shutdown.md). Default 300000 ms |
| `QUEUECUMBER_TERMINATION_MS` | Shutdown budget after SIGTERM. Default 50000 ms |

With automatic sizing, workflow and async activities share processes. Use `queuecumber worker plan` to preview capacity. A zero pool count starts its first process on demand. Scaling the last container to zero requires an independent watcher. See [deploy and drain](../guides/deploy.md).

### Budget PostgreSQL connections

Each worker opens query connections on demand. Allow three additional direct connections per replica for LISTEN, coordinator election and log persistence. The elected coordinator opens two more direct connections per journal, one for metrics and one for cleanup. With four replicas and the default pool size, budget up to 32 query connections and 14 direct connections. Count the management service, observer, relay and application pools separately. With PgBouncer, count client connections to the pooler separately from server connections to PostgreSQL.

Use a PostgreSQL connection URI for native processes. For encrypted connections with a publicly trusted certificate, use `sslmode=require` and a host matching the certificate. The Rust client verifies the certificate against its bundled public roots. SQLAlchemy driver prefixes and libpq certificate file options are specific to their clients.

## Health checks

* `/startupz` confirms initial registration and warmup.
* `/livez` checks whether the supervisor is progressing.
* `/readyz` checks registration, database connectivity, required pools and drain status.
* `/metrics` exposes a local snapshot. Keep this port private.

## Observability

| Variable | Process | Purpose |
| --- | --- | --- |
| `QUEUECUMBER_HTTP` | Worker | Serves [Prometheus metrics](../observability/metrics.md) and probes on the same address |
| `QUEUECUMBER_LOG_STORAGE_ENABLED` | Worker | Save this worker’s attempt logs in the journal. Default `true`. Set `false` or `0` to skip storage. The [journal policy](../backend/maintenance.md) still applies. |
| `QUEUECUMBER_LOG_MAX_SIZE` | `db migrate` | Journal budget in bytes or with B, KiB, MiB, GiB. Default `1GiB`. Use `0` to disable storage. |
| `QUEUECUMBER_LOG_RETENTION` | `db migrate` | Positive duration in seconds or with s, m, h, d. Default `72h`. |
| `QUEUECUMBER_LOG_EVICTION_HIGH` | `db migrate` | Start at this percentage. Default `90`. |
| `QUEUECUMBER_LOG_EVICTION_LOW` | `db migrate` | Stop at this percentage. Default `75`. Require `0 ≤ low < high ≤ 100`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Worker | Full OTLP/HTTP URL including the trace path. Unset disables trace export. |
| `QUEUECUMBER_TRACE_URL` | Management API | HTTPS template with `{id}` for the trace ID |
| `QUEUECUMBER_LOGS_URL` | Management API | HTTPS template with `{id}` for the attempt ID |

The URL templates add links to the run graph. Configure [log collection and trace export](../observability/traces.md) separately.

## Management

Load [named keys and scopes](../deployment/access.md) from `QUEUECUMBER_API_KEYS`. Set `QUEUECUMBER_CLUSTERS` to map each cluster to a DSN variable and its allowed permissions. Set `QUEUECUMBER_SESSION_SECRET` for shared cookies and cursors. `QUEUECUMBER_CACHE_DSN` optionally selects a migrated journal for offline snapshots. It defaults to the first cluster in alphabetical order. `QUEUECUMBER_UI_DIR` selects an installed panel. Keep `127.0.0.1:8170` private.

Set `QUEUECUMBER_CATALOG_FILE` to a trusted [exported application catalog](http.md) on the API or migration host. The server caches it until restart. When unset, the server runs the Python exporter on first use. A new manual start still needs the registered Python callback.
