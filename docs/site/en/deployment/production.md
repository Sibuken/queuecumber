# Prepare for production

Start with the [order API](../integrations/fastapi.md). Use a staging environment with the same roles, network paths and resource limits as your service. Replace the disposable databases and automatic table creation before accepting real orders.

## 1. Separate responsibilities

```text
HTTP ──▶ FastAPI ──▶ orders + outbox ──▶ relay ──▶ journal
                         ▲                           ▲
                         └── packing activity ◀── workers
```

| Process | Give it | Check |
| --- | --- | --- |
| API | Orders database, authenticated callers | Duplicate POST returns the same status URL |
| Relay | Outbox access and journal start privileges | Pending count falls and the run ID appears |
| Migrator | Journal owner connection and trusted handler module | Catalog matches the worker image |
| Worker | Worker role, direct listener and activity dependencies | Ready session on the active build |
| Operator | Scoped management permissions | Can inspect an order without exposing database credentials |

The packing activity also writes a slip to the orders database. Grant it access to that table. With [one database](../guides/databases.md), use a shared transaction and omit the relay.

## 2. Install the schema

Choose a PostgreSQL 15 journal. Back it up before upgrades. Use a single application artifact for migration and worker startup. Set `QUEUECUMBER_APP` and `QUEUECUMBER_BUILD` consistently. Use `001` for the initial active build in a fresh journal.

```bash
queuecumber db migrate
```

Check the [Refinery revision and worker protocol](../backend/migrations.md) after migration. For two databases, also [install and verify the outbox](../backend/outbox.md) with the application database login.

Print the role definitions with `queuecumber db sql roles`. As a database administrator, apply them to the intended journal using psql with `ON_ERROR_STOP` in one transaction. Assign `qc_worker` to the worker login and `qc_watcher` to an independent observer when needed. Use separate credentials for migration, relay and normal operation. Worker privileges span tenants. Run trusted handler code only.

## 3. Start the service

Choose [systemd](host.md), [Compose](compose.md) or [Kubernetes](kubernetes.md). Keep credentials out of images. The Rust worker opens PostgreSQL connections without native TLS. For links across hosts, provide a protected transport such as a local authenticated TLS proxy preserving the listener session. Expose probes only to monitoring. Protect management access with authentication, a trusted origin and TLS.

Warm workers before routing orders. Check [capacity](scaling.md), the active generation and [metrics](../guides/monitoring.md). Keep enough headroom to run two builds during an upgrade.

Connect [Prometheus and Grafana](../observability/metrics.md). Follow a test order through [executor logs and OpenTelemetry](../observability/traces.md) and confirm an operator can find the same attempt from the run timeline.

## 4. Exercise failure paths before opening traffic

- Submit 11 units twice. Verify one order, one accepted run and one two-box slip.
- Interrupt the relay in staging. Verify that pending delivery recovers with the original request key.
- [Drain a worker](shutdown.md) during a wait. Reopen the same run and verify the result.
- Test a provider timeout. Verify that operators can [reconcile the receipt](../guides/recovery.md).
- Restore a backup in isolation and [compare external records](../guides/restore.md). Verify access to the backup and WAL archive.

Open traffic gradually. Watch queue age, failed attempts, executor restarts and outbox lag. Keep a [compatible rollback build](../guides/deploy.md) available.
