# Command line

The `queuecumber` binary is built by Cargo and included in the Docker image. The Python wheel supplies the SDK. Run local commands with [the environment for their role](configuration.md).

## Local processes

| Command | Purpose |
| --- | --- |
| `queuecumber db migrate` | [Upgrade the journal with Alembic](../backend/migrations.md) and publish the application catalog in one transaction |
| `queuecumber outbox migrate` | Install [qc_starts and its index](../backend/outbox.md) in the application database |
| `queuecumber outbox relay [--watch]` | Forward one batch to Queuecumber or keep polling with --watch |
| `queuecumber outbox status` | Show pending and review counts and delivery lag |
| `queuecumber worker start` | Start the supervisor and executors |
| `queuecumber ui` | Start the management API and optionally serve an installed panel |
| `queuecumber --version` | Show the binary version |

Builds with packaged SQL provide `queuecumber db sql roles`, `queuecumber db sql queue-waits` and `queuecumber db sql queue-locks`. These commands print SQL without executing it. See [database roles](../deployment/production.md) and [queue diagnostics](../guides/queues.md).

## Read a run

The management API must already be running. The packing tutorial alone does not start it. Use a configured cluster named `demo` and a user authorised for tenant `shop`. Set `RUN_ID` to a run in that scope. Supply a fresh one-time login code on standard input for each command. Keep codes out of shell arguments and logs.

```bash
queuecumber run get "$RUN_ID" --cluster demo --namespace cloud \
  --tenant shop --token-stdin --json
```

Replace `get` with `history` for recorded events or `graph` for execution intervals. For logs, use `run logs "$RUN_ID" --attempt "$ATTEMPT_ID"` with the same scope and the additional log permission.

## Activate a build

The next example changes a deployment. Use it only after [preparing the switch](../guides/deploy.md). It assumes the current generation is 3 and build B is ready.

```bash
queuecumber deployment activate cloud --build-id b \
  --expected-generation 3 --cluster demo --namespace cloud \
  --reason rollout --idempotency-key rollout-b-3 --token-stdin --json
```

The accepted generation is 4. If the response is lost, repeat the original request with a fresh login code and the same idempotency key. A stale generation on a new operation means another change occurred. Read the deployment again before deciding how to proceed.

## Management commands

[Investigate an order](../guides/cli.md) for a complete session. Supply the cluster and namespace for each scoped request. Add a tenant for tenant resources. Changes require a reason and an idempotency key.

| Resource | Commands |
| --- | --- |
| Identity | `auth login`, `auth status`, `auth logout` |
| Catalog | `cluster list`, `workflow list` |
| Runs | `run list`, `run get`, `run history`, `run graph`, `run logs`, `run input`, `run result` |
| Run actions | `run start`, `run cancel`, `run signal`, `run review`, `run rerun` |
| Schedules | `schedule list`, `schedule get`, `schedule apply`, `schedule pause`, `schedule resume` |
| Infrastructure | `worker list`, [worker drain](../deployment/shutdown.md), `deployment get`, `deployment activate`, [queue list](../guides/queues.md), `limit list` |
| Investigation | `review list`, `audit list`, `notification list` |
