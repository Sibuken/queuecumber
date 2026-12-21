# Installing and upgrading PostgreSQL 15 deployments

Run commands from the repository root. Build the local release example with `docker build -t queuecumber:local .`. For deployments, assign distinct immutable build IDs and use verified image digests. Both builds need capacity for their routes during handover. Record the generation, sessions and open runs and take a backup.

## Business database and outbox

Target the Queuecumber migrator at the journal database. Only qc_starts and its index are required in the business database. First supply its migration credentials through QUEUECUMBER_OUTBOX_DSN.

```sh
docker run --rm --network "$QC_NETWORK" -e QUEUECUMBER_OUTBOX_DSN "$QC_IMAGE" queuecumber outbox migrate
```

After migrating the journal and registering handlers, switch to separate runtime logins. Grant the application SELECT, INSERT and UPDATE on qc_starts and grant the relay SELECT and UPDATE. Configure matching search paths. The relay uses QUEUECUMBER_OUTBOX_DSN for the business database and QUEUECUMBER_DSN for the journal with permission to call the start function and access its data. Run one batch, check status, then supervise the continuous relay.

```sh
docker run --rm --network "$QC_NETWORK" -e QUEUECUMBER_OUTBOX_DSN -e QUEUECUMBER_DSN "$QC_IMAGE" queuecumber outbox relay
docker run --rm --network "$QC_NETWORK" -e QUEUECUMBER_OUTBOX_DSN "$QC_IMAGE" queuecumber outbox status
docker run --rm --network "$QC_NETWORK" -e QUEUECUMBER_OUTBOX_DSN -e QUEUECUMBER_DSN "$QC_IMAGE" queuecumber outbox relay --watch
```

## Compose

1. Create a dedicated network and database. Provide the schema owner's direct QUEUECUMBER_LISTEN_DSN and a separate WORKER_DSN through a secret store. Workers need no ownership, Docker access, panel keys or the cookie signing secret. Run trusted code within one database. SQL functions use caller privileges, so the worker role can access every tenant's data. Never expose it to external clients.
2. Set QC_NETWORK, QC_IMAGE, QUEUECUMBER_APP=release and `QUEUECUMBER_POOLS='{"workflow":1,"async_io":2,"isolated":1,"blocking_io":1}'`. Run the compatible migration once.

```sh
docker run --rm --network "$QC_NETWORK" -e QUEUECUMBER_LISTEN_DSN -e QUEUECUMBER_APP -e QUEUECUMBER_BUILD "$QC_IMAGE" queuecumber db migrate
docker run --rm "$QC_IMAGE" queuecumber db sql roles > roles.sql
psql -X -v ON_ERROR_STOP=1 -1 -f roles.sql
```

Use PGHOST, PGDATABASE and a separate administrator role for psql. Assign qc_worker to the worker login and qc_watcher to the observer. Configure named API keys as described in the [management setup](development.md#management). Reserve connections for management, migration, overlapping groups, Python, metrics, LISTEN and lease renewal. Restrict port 8080 to monitoring.

3. Start the first group and verify its health. Use distinct project names. Even initial activation needs the current generation. For upgrades supply a new QC_IMAGE and repeat migration with B's QUEUECUMBER_BUILD before bringing up B.

```sh
QC_BUILD=a docker compose -p cloud-a -f examples/deployment/compose/compose.yaml up -d --wait
QC_BUILD=b docker compose -p cloud-b -f examples/deployment/compose/compose.yaml up -d --wait
```

4. Keep A if migration, warmup or compatibility checks fail. Otherwise use the [activation commands](development.md#processes-and-rolling-upgrades) with the expected generation and a unique operation key. PostgreSQL grants admission separately from readiness. Wait until all recorded A sessions report DRAINED before removal. After an interruption inspect the journal and retry the original command with the same key.

```sql
select namespace, worker_group, build, generation from queuecumber.deployments;
select id, build, mode, ready, expires_at from queuecumber.worker_sessions order by registered_at;
select run_id, step_id, build, lease_until from queuecumber.attempts where state='RUNNING';
```

5. Remove only cloud-a after A finishes. To roll back, warm the previous compatible image in a separate group and activate it with the current generation. Never decrement the generation. If history is incompatible keep B and prepare a compatible fix. Never restore an older database to roll back code.

## Kubernetes

Use an isolated namespace. Supply worker QUEUECUMBER_DSN and QUEUECUMBER_LISTEN_DSN through the worker-db Secret. Run the migrator first using a separate Secret and the same command as Compose. Set image and build in examples/deployment/kubernetes/worker.yaml. Create separate worker-a and worker-b Jobs. Set parallelism and completions equally for multiple replicas. Wait for B readiness, activate via the API, then await DRAINED for all A sessions and Complete for the old Job. Until then keep the Job and its parallelism intact. Avoid in-place replacement. Allow 50 seconds for worker shutdown within the platform's 60-second SIGTERM budget.

## Waking idle workers

Keep at least one replica unless an observer is active. Zero for a pool in QUEUECUMBER_POOLS tells a live supervisor to launch the first executor on demand. A candidate warms every route before activation. Local executors stay alive until drain.

To scale to zero containers, supervise `queuecumber watch cloud-b --file examples/deployment/compose/compose.yaml` on the host with Compose variables, QC_BUILD=b and WATCH_DSN. Before removing the last replica run `queuecumber watch cloud-b --check-minimum 0`. It rejects missing or stale watcher registration. Drain normally and recheck registration before removal. The watcher can launch only the worker service in examples/deployment/compose/compose.yaml. Use a fresh project name for each image.

For Kubernetes with KEDA use examples/deployment/kubernetes/demand.yaml and the watcher-db Secret with WATCH_DSN. Match the build in SQL, container and ScaledJob name. Verify trigger readiness and external metric visibility before removing the warm Job. Drain running Jobs. Both examples use the default queue. Retain the warm group if the metric is unavailable.

## Image checks

Run `uv sync --locked --extra postgres` to install development tools. Then `.venv/bin/python tools/supply.py` checks the compatible Python requirements against the lock and lists pinned components. The --images option lists Trivy targets including Queuecumber and the Rust and Python base images. External PostgreSQL and PgBouncer stay in inventory and integration tests. Their infrastructure operator owns updates and package scans.

## Disabling a vulnerable route

Stop new proxy requests and revoke start permission for the workflow. Pause its schedules, relay and watchers. If a safe image is ready, switch admission and wait for drain. Otherwise drain every serving session, prevent automatic restarts and verify that no new attempts start. For a disabled UI rotate affected keys and the shared signing secret, close the route and temporarily unset QUEUECUMBER_UI_DIR. Record the component, digest, fixed version and exposure window. Reopen only after verifying the patched inventory, permissions, isolation and open histories.
