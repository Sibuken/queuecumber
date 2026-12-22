# Upgrade Queuecumber

A release can change the Python SDK, Rust worker and PostgreSQL journal independently. Treat the application build ID as a separate value. A successful package install tells you nothing about replaying open orders.

**From 0.4.1 to 0.5.0**, back up the journal and test the upgrade on a restored copy. Run `queuecumber db migrate` with the new binary and your application registry. Revisions 5 through 8 extend the existing journal. Check the [migration history](../backend/migrations.md) and review [automatic worker sizing](scaling.md) before switching workers.

**Upgrading from 0.4.0 to 0.5.0 requires a fresh journal.** The V1 migration changed after the 0.4.0 tag. Refinery checks its checksum. Drain the previous deployment and keep its journal with its original binary. A fresh journal has no record of previous idempotency keys.

## Record the running combination

For a packaged installation, run these checks inside the worker environment. For a source checkout, record the source revision and container digest too. Package metadata may be absent when importing from a source directory.

```bash
python -c "from importlib.metadata import version; print(version('queuecumber'))"
queuecumber --version
```

```sql
SELECT version, name, checksum FROM queuecumber.schema_migrations ORDER BY version;
SELECT version FROM queuecumber.schema_version;
SELECT namespace, worker_group, generation, build
FROM queuecumber.deployments;
```

Refinery tracks schema revisions. The worker checks the storage protocol. The active deployment selects a build for new work. Compare all three before and after the switch.

## Rehearse on a copy

1. Install the worker and SDK together from the [same wheel](host.md). Pin dependencies and choose a new `QUEUECUMBER_BUILD`. Preserve the previous image and back up the journal.
2. Isolate the copy from live workers and external services. Redirect activities to test providers. Run [migrations and registration](../backend/migrations.md) with the incoming build. Resolve catalog conflicts before starting it.
3. Check old and new clients, an open signal wait, a retry, an old input and a new start. Confirm [replay compatibility](../guides/evolution.md). If both builds cannot safely share the upgraded journal, plan a maintenance window and drain incompatible work first.

## Switch and verify

Run the tested migration once on the target. For compatible builds [warm the replacement and activate it](../guides/deploy.md). Check a test order from submission through completion before changing all producers. Watch queue age, failed attempts, reviews and replay errors. Wait for old sessions to drain.

Stop the rollout on unexpected failures. Reactivate the previous image only if it supports the current schema and payloads. The baseline migration has no downgrade. If data recovery is necessary, [restore and reconcile](../guides/restore.md) before resuming execution.
