# Upgrade Queuecumber

A release can change the Python SDK, Rust worker and PostgreSQL journal independently. Treat the application build ID as a separate value. A successful package install tells you nothing about replaying open orders.

## From 0.9.0 to 0.9.1

Back up the journal. Deploy SDK and worker 0.9.1 with [journal V19](../backend/migrations.md).
V19 backfills submission times and adds lookup indexes. Allow time for this before
switching clients. Apply the updated roles script. Existing static policies remain
usable until the first operator request. Follow the [reader rollout](subscriptions.md)
to enable live updates. Keep the application outbox unchanged.

Before deploying the SDK, update any `authorize` allowlist. In addition to
`read` on a run ID, grant `read_workflow` on the workflow names the caller may
inspect and `read_result` on those whose outcomes they may receive. These checks
also apply to [existing run handles](../reference/client.md).

## From 0.8.x to 0.9.0 (journal V18)

Back up the journal and run `queuecumber db migrate` as its owner using a build with V18. Existing signal definitions keep working. Update both the SDK and the workers. Publish a new definition version with the workflow catalog and provision [start permissions](subscriptions.md) before switching the binding. Drain or isolate old messages if the new rule changes their interpretation. Before rolling back, pause the new bindings, finish queued workflows and restore the old definitions and worker policies. Preserve the journal and its request keys.

If you use the supplied roles, reapply the output of `queuecumber db sql roles` as the journal owner to grant `qc_subscription_admin` access to `subscription_validate(jsonb)`. Run `queuecumber worker plan --json` with the new catalog and check reader capacity before raising concurrency.

## From 0.8.0 to 0.8.1 (journal V17)

Back up the journal. Run `queuecumber db migrate` once as the journal owner with a build containing [V17](../backend/migrations.md). Verify revision 17 in `queuecumber.schema_migrations`. The update preserves existing assignments and grants. Leave V17 installed if you return to 0.8.0 workers. The smaller connection budget and [new pool metrics](subscriptions.md) take effect as you replace workers. The application outbox needs no changes.

## From 0.7.x to 0.9.0

Back up the journal. The 0.9.0 worker includes the RabbitMQ reader. Existing workflows can continue without RabbitMQ when you leave the subscription policy unset.

1. Install 0.9.0. With the journal owner connection and your application registry, run `queuecumber db migrate`. Verify [revisions 14 through 18](../backend/migrations.md) in `queuecumber.schema_migrations`. The application outbox needs no migration.
2. Reapply the SQL from `queuecumber db sql roles` as the schema owner if you use the supplied roles. Reserve `qc_subscription_admin` for the trusted service that manages subscriptions.
3. Deploy matching workers, clients, gateway and [panel](access.md). Verify an existing workflow. To enable readers, provision the queues and deploy the [catalog and policy](subscriptions.md). Check that each instance reaches `RUNNING` at the requested revision before switching publishers.

To roll back the reader deployment, pause the subscriptions and drain their consumers. Check the broker backlog before restoring the previous build. Keep the migrated journal. Workers from 0.7.x can execute ordinary workflows but cannot own subscriptions.

## From 0.6.x to 0.9.0

Back up the journal and schedule a maintenance window. V13 builds a partial index on open runs, which can block writes during migration. Pause producers, drain workers and stop old workers and gateways.

1. Install 0.9.0. With the journal owner connection and your application registry, run `queuecumber db migrate`. Verify [revision 18](../backend/migrations.md) in `queuecumber.schema_migrations`. The separate application outbox needs no migration.
2. If you use `qc_worker`, reapply the grants from `queuecumber db sql roles` as the schema owner. Review equivalent grants on `signal_receipts` for custom roles.
3. Start the new workers and gateway with the [matching panel](access.md). Check a test run before resuming producers. Keep the existing run-ID API for retries that began on 0.6.x. Only [signals sent by workflow ID](../examples/volume-events.md) create cross-run receipts.

## From 0.5.0 to 0.9.0

**Export any operator audit records you need before migrating.** V12 drops the operator, reason, request and outcome columns. The remaining command receipts support retries. They cannot reconstruct the old audit trail.

1. Back up the journal and rehearse on a restored copy. Review the [storage budget](../backend/maintenance.md). V9 rewrites log buffers and the coordinator can evict older logs before their usual expiry.
2. Remove `audit.read`, calls to the audit endpoint, `--reason` in CLI commands and `reason` in management payloads and in `Client.resume()` and `Client.rerun()`. Resolve outstanding requests first. A retry with an old key and a changed body can return HTTP 409. Look up the original run before issuing a new key.
3. Pause producers, drain workers and stop old workers and gateways. Run `queuecumber db migrate` with the new application registry. Check [revisions 9 through 18](../backend/migrations.md) and reapply worker grants if using `qc_worker`. Leave the application outbox unchanged.
4. Start matching 0.9.0 workers, gateways, panel assets and clients. Verify a test order before resuming production. To roll back, restore the backup with the previous binaries and [reconcile external operations](../guides/restore.md).

## Earlier releases

From 0.4.1, the same procedure also applies revisions 5 through 8. Review [automatic worker sizing](scaling.md).

**Upgrading from 0.4.0 or earlier requires a fresh journal.** The V1 migration changed after the 0.4.0 tag. Refinery checks its checksum. Drain the previous deployment and keep its journal with its original binary. A fresh journal has no record of previous idempotency keys.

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
