# Command line

The Docker image and platform wheels from 0.4.1 include the `queuecumber` executable. Follow the [installation guide](../deployment/host.md) and use [the environment for each role](configuration.md).

## Local processes

| Command | Purpose |
| --- | --- |
| `queuecumber catalog export` | Write the application catalog to standard output for the [management API](http.md) |
| `queuecumber db migrate` | [Upgrade the journal with Refinery](../backend/migrations.md) and publish the application catalog in one transaction |
| `queuecumber db migrate --schema-only` | Apply embedded migrations without loading an application or publishing a catalog |
| `queuecumber outbox migrate` | Install [qc_starts and its index](../backend/outbox.md) in the application database |
| `queuecumber outbox relay [--watch]` | Forward one batch to Queuecumber or keep polling with --watch |
| `queuecumber outbox status` | Show pending and review counts and delivery lag |
| `queuecumber watch PROJECT --file FILE` | Observe demand and start the [Compose worker](../deployment/compose.md) on the Docker host |
| `queuecumber watch PROJECT --file FILE --once` | Wait for demand, ensure the worker is running and print the database detection time as JSON |
| `queuecumber watch PROJECT --check-minimum 0` | Check for a live observer with the same project and `QC_BUILD` before scaling to zero |
| `queuecumber worker plan [--json]` | Preview [pool sizing](../deployment/scaling.md) against the current journal without starting a worker |
| `queuecumber worker start` | Start the supervisor and executors |
| `queuecumber ui` | Start the management API and optionally serve an installed panel |
| `queuecumber --version` | Show the binary version |

Builds with packaged SQL provide `queuecumber db sql roles`, `queuecumber db sql queue-waits` and `queuecumber db sql queue-locks`. These commands print SQL without executing it. See [database roles](../deployment/production.md) and [queue diagnostics](../guides/queues.md).

## Read a run

The management API must already be running. The packing tutorial alone does not start it. Use a configured cluster named `demo` and a user authorised for tenant `shop`. Set `RUN_ID` to a run in that scope. Supply an API key on standard input for each command. Keep keys out of shell arguments and logs.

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
  --idempotency-key rollout-b-3 --token-stdin --json
```

The accepted generation is 4. If the response is lost, repeat the original request with an API key and the same idempotency key. A stale generation on a new operation means another change occurred. Read the deployment again before deciding how to proceed.

## Management commands

[Investigate an order](../guides/cli.md) for a complete session. Supply the cluster and namespace for each scoped request. Add a tenant for tenant resources. Changes require an idempotency key.

| Resource | Commands |
| --- | --- |
| Identity | `auth login`, `auth status`, `auth logout` |
| Catalog | `cluster list`, `workflow list` |
| Runs | `run list`, `run get`, `run history`, `run graph`, `run logs`, `run input`, `run result` |
| Run actions | `run start`, `run cancel`, `run signal`, `run review`, `run rerun` |
| Schedules | `schedule list`, `schedule get`, `schedule apply`, `schedule pause`, `schedule resume` |
| Infrastructure | `worker list`, [worker drain](../deployment/shutdown.md), `deployment get`, `deployment activate`, [queue list](../guides/queues.md), `limit list` |
| Investigation | `review list`, `notification list` |

## Subscription commands

See [offline validation and testing](subscriptions.md) and [reader startup, key generation and rotation](../deployment/subscriptions.md).

```sh
queuecumber subscriptions validate --plan plan.json
queuecumber subscriptions test --plan plan.json --input event.json
queuecumber subscriptions explain --plan plan.json --input event.json
```

Use `test` for the projected signal and `explain` for a summary without event values.
