# Install and upgrade the PostgreSQL journal

First identify the database that will store workflow history. In a [shared database](../guides/databases.md), run the journal migration alongside your application migrations. With two databases, run it only against the journal. The orders database has a [separate outbox installer](outbox.md).

## 1. Check the target

The Rust binary embeds the SQL migrations. Use a direct PostgreSQL connection for the journal owner in `QUEUECUMBER_LISTEN_DSN`. Inspect the target with that connection.

```sql
SELECT current_database(), current_user,
       to_regclass('queuecumber.schema_version') AS protocol_table,
       to_regclass('queuecumber.schema_migrations') AS revision_table;

SELECT schemaname FROM pg_catalog.pg_tables WHERE tablename = 'qc_starts';
```

A fresh journal has no protocol or revision table. If the intended database is a business outbox, stop and check the DSN. The installer refuses to create a fresh journal in a database containing a `qc_starts` table, even in a different schema.

## 2. Migrate and register the application

For a fresh installation with the label handlers, run from the repository root. For an existing deployment, use the actual import target and immutable build ID of the incoming worker.

```bash
export QUEUECUMBER_APP=examples.labels:app
export QUEUECUMBER_BUILD=001
queuecumber db migrate
```

The CLI imports the configured Python application to describe its handlers. Rust takes a PostgreSQL advisory lock, applies the embedded migrations with Refinery, verifies the storage protocol and publishes the handlers, rate policies and schedules in one transaction. A conflict rolls back the transaction. Repeating the command verifies the recorded checksums and skips applied revisions.

### Run without Python on the database host

Export the catalog on a machine with the application installed. Treat the file as trusted deployment input. Regenerate it for each build.

```bash
QUEUECUMBER_APP=examples.labels:app QUEUECUMBER_BUILD=001 queuecumber catalog export > catalog.json
```

Transfer the file to the migration host and run the native command.

```bash
QUEUECUMBER_CATALOG_FILE=./catalog.json queuecumber db migrate
```

To prepare an empty schema before the application is available, use `queuecumber db migrate --schema-only`. Publish a catalog with the full command before starting workers.

## 3. Verify the journal

```sql
SELECT version, name, applied_on, checksum FROM queuecumber.schema_migrations ORDER BY version;
SELECT version FROM queuecumber.schema_version;
SELECT name FROM queuecumber.catalog
WHERE name IN ('orders.pack.v1', 'orders.label.v1')
ORDER BY name;
```

| Check | Expected result |
| --- | --- |
| `queuecumber.schema_migrations` | This checkout installs `1 journal`, `2 result_notify`, `4 timer_lease_batches`, `5 parent_completion`, `6 retention_backlog`, `7 retention_categories`, `8 fifo_claim`, `9 log_budget`, `10 completion_writes`, `11 retention_probes`, `12 command_receipts`, `13 workflow_signals`, `14 subscriptions`, `15 subscription_placement`, `16 subscription_providers`, `17 subscription_renewals`, `18 subscription_starts` and `19 operation_reads_and_subscription_policies` |
| `queuecumber.schema_version` | Worker storage protocol `1` |
| `queuecumber.catalog` | Both label handlers for this example |

The application can keep its own Alembic version table in its schema. If application migrations inspect all schemas, exclude `queuecumber` from their autogeneration scope. Review grants with `queuecumber db sql roles` and [assign runtime roles](../deployment/production.md) before starting workers.

## Existing installations

A journal created by 0.4.1 or 0.5.0 can be upgraded in place with `queuecumber db migrate`. Installations from 0.4.0 or earlier require a fresh journal. It does not import history from earlier Queuecumber installers. Keep an existing journal and its matching binary together. Test this build in a separate database. A checksum mismatch means an applied migration differs from the binary. Stop and check the build before proceeding. Never change a recorded checksum to bypass the check.

V9 computes the size of existing attempt logs and builds an age index. Schedule a maintenance window for the rewrite of `log_buffers`. Reapply the grants from `queuecumber db sql roles` if you use `qc_worker`. Review the [shared log budget](maintenance.md) before restarting workers. The default may remove older log text before expiry.

V10 stores the attempt token once and writes the completion status and acknowledgement together. It can replay acknowledgements written before the upgrade. Existing messages keep their original format. V11 uses the existing cleanup index to narrow the search for expired history. Both migrations replace PostgreSQL functions without rewriting journal tables. They leave retention periods and result notifications unchanged.

V12 replaces `audit` with `command_receipts`. **Export the operator audit history before migration.** The old metadata is permanently removed. Follow the [upgrade procedure](../deployment/upgrade.md) to switch clients and gateways together.

V13 adds a partial index on open runs and the `signal_receipts` table for [business-addressed signals](../reference/client.md). Index creation can block writes. Schedule the migration and reapply grants from `queuecumber db sql roles` for `qc_worker` before restarting workers.

V14 adds the [managed subscription registry](../deployment/subscriptions.md), ownership and command receipts. Reapply the role script before enabling readers. Existing V13 workers can serve ordinary workflows during the transition.

V15 checks secret versions and worker capacity when placing subscriptions. Reapply the output of `queuecumber db sql roles` to grant `qc_worker` access to `subscription_snapshot()`. When upgrading from the V14 preview, replace the subscription workers. Older replicas do not advertise secret versions and cannot claim new `SecretRef` bindings.

V16 validates application provider names and includes them in worker selection. It updates two journal functions without adding tables or copying credentials.

V17 replaces the subscription worker function and preserves its grants. Lease checks still run every five seconds. Only leases with 16 seconds or less remaining require a write. Existing V16 workers can use the updated function.

V18 records permitted start targets in the subscription catalog and checks them during assignment and delivery. Existing bindings retain signal permissions only. Event starts use the existing request keys and command queue. No new table is required. Reapply the output of `queuecumber db sql roles` to let `qc_subscription_admin` validate placement.

V19 adds indexed request-key and resource history [reads](../reference/client.md).
It initializes the submission timestamp on existing runs using their prior eligibility
time. Schedule a maintenance window for the backfill and index builds on large journals.

The same migration adds the durable per-replica policy table and protects the worker registration
entry point. Reapply the roles script. Use SDK and worker 0.9.1 together with V19
for [live policy changes](../deployment/subscriptions.md) and operation recovery.

Run `queuecumber db migrate` from the updated package once per journal database. No migration is needed in the application's outbox database for revisions 9 through 19.
