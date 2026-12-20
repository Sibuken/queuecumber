# Deploy a new build while work is running

Suppose worker A is printing labels. Build B changes the printer client. Keep both builds connected to the same PostgreSQL database until A has finished all its accepted work.

## Before the switch

Use a distinct build ID for B. Allow enough database connections and executor capacity for both groups. Back up the database, then run `queuecumber db migrate` with a migration role. Schema changes must remain compatible with A. Check that B can replay open histories.

In Compose, use different project names. In Kubernetes, create separate Jobs. Start B and check `/readyz`. If a dependency fails to initialise, keep A active and inspect B's logs.

## Switch admission

Read the current generation and session IDs using the management API or the following administrator query.

```sql
SELECT build, generation FROM queuecumber.deployments
WHERE namespace = 'cloud' AND worker_group = 'cloud';

SELECT id, build, mode, ready, expires_at
FROM queuecumber.worker_sessions
ORDER BY registered_at DESC;
```

Use [deployment activate](../reference/cli.md) with the observed generation. Readiness is a prerequisite. The database transaction determines which build can take new attempts.

## Wait for drain

1. Confirm that the generation advanced and B is taking new attempts.
2. Confirm that the old sessions entered `DRAINING`. They keep renewing leases for work already accepted.
3. Remove A only after every old session reports `DRAINED`. A warning about a slow drain is a reason to inspect the attempt.

To roll back, warm a compatible previous build and request a new activation with the latest generation. If the check fails, keep the current build active. For database recovery, stop admission and [reconcile external effects](restore.md) before allowing retries.

The repository contains [deployment templates](https://github.com/Sibuken/queuecumber/tree/master/examples/deployment). Review secrets, network isolation and role grants for your environment.
