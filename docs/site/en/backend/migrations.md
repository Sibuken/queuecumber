# Install and upgrade the PostgreSQL journal

First identify the database that will store workflow history. In a [shared database](../guides/databases.md), run the journal migration alongside your application migrations. With two databases, run it only against the journal. The orders database has a [separate outbox installer](outbox.md).

## 1. Check the target

Use the [PostgreSQL extra](client.md) and a trusted application module available to the migrator. Set `QUEUECUMBER_LISTEN_DSN` to a direct PostgreSQL connection for the journal owner. On that same connection, inspect the target before running the migration.

```sql
SELECT current_database(), current_user,
       to_regclass('queuecumber.schema_version') AS protocol_table,
       to_regclass('queuecumber.alembic_version') AS revision_table;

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

The CLI invokes `python -m queuecumber.storage`. You can use that entry point directly with the PostgreSQL extra. Both paths use the packaged Alembic environment. You do not need to create an `alembic.ini` or add the journal to your application's revision chain.

One transaction takes an advisory lock, upgrades the journal to the packaged Alembic head, checks the worker protocol and publishes handlers, rate policies and schedules. A registration conflict rolls back the transaction. Run the command when publishing an application build even if the schema is already current.

## 3. Verify the journal

```sql
SELECT version_num FROM queuecumber.alembic_version;
SELECT version FROM queuecumber.schema_version;
SELECT name FROM queuecumber.catalog
WHERE name IN ('orders.pack.v1', 'orders.label.v1')
ORDER BY name;
```

| Check | Expected result |
| --- | --- |
| `queuecumber.alembic_version` | The installed Alembic revision. The baseline is `0001_journal`. |
| `queuecumber.schema_version` | Worker storage protocol `1` |
| `queuecumber.catalog` | Both label handlers for this example |

The application can keep its own Alembic version table in its schema. If application migrations inspect all schemas, exclude `queuecumber` from their autogeneration scope. Review grants with `queuecumber db sql roles` and [assign runtime roles](../deployment/production.md) before starting workers.

## Upgrade a journal without Alembic metadata

Back up the journal and rehearse the upgrade on an isolated copy. The baseline recognizes a complete Queuecumber 0.1.0 journal by checking its tables, required routines and sequence. It adopts the existing objects in place. Compare open run IDs, history and the active deployment before and after the migration.

An incomplete installation or an unsupported protocol stops the migration. Check the database, schema owner and missing objects. Do not stamp a revision or edit either version table to bypass validation.

For an application rollback, [activate a compatible build](../guides/deploy.md). The journal baseline has no downgrade operation. If the database itself must be reverted, [restore a backup and reconcile external effects](../guides/restore.md).
