# Deploy with Docker Compose

For a self-contained database and worker, run the [label tutorial](../tutorial/first-workflow.md). For an existing PostgreSQL journal, use [examples/deployment/compose/compose.yaml](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/compose/compose.yaml). It starts workers on an existing Docker network.

## Build and migrate

Start at the repository root. Set `QC_NETWORK` to a network with access to PostgreSQL. Supply the owner's direct `QUEUECUMBER_LISTEN_DSN` for the migration and a separate `WORKER_DSN` for the service through your secret store. The sample uses the bundled label handlers. For your own application install its modules and dependencies in the image and change the import target.

```bash
export QC_IMAGE=queuecumber:labels
export QC_BUILD=001
export QUEUECUMBER_BUILD="$QC_BUILD"
export QUEUECUMBER_APP=examples.labels:app
export QUEUECUMBER_POOLS='{"workflow":1,"async_io":2}'
docker build -t "$QC_IMAGE" .
docker run --rm --network "$QC_NETWORK" \
  -e QUEUECUMBER_APP -e QUEUECUMBER_BUILD -e QUEUECUMBER_LISTEN_DSN \
  "$QC_IMAGE" queuecumber db migrate
```

Use an immutable image reference for deployment. After migration, [assign the worker role](production.md) and remove the owner credentials from the runtime environment. This template uses the same direct worker DSN for queries and notifications. For [PgBouncer](../guides/databases.md), override the query DSN separately.

## Start two replicas

```bash
docker compose -p labels-a -f examples/deployment/compose/compose.yaml up -d --wait --scale worker=2
docker compose -p labels-a -f examples/deployment/compose/compose.yaml ps
```

Both workers should be healthy. The port stays inside the containers. Query a replica from inside the service.

```bash
docker compose -p labels-a -f examples/deployment/compose/compose.yaml exec -T worker \
  python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8080/readyz').status)"
```

Run a client against the same journal. Check that the run completes once and the queue drains. If the workers are healthy but idle, check the [active build](../guides/deploy.md). Use a new Compose project name for each build so the old group can finish. After [draining](shutdown.md) the old group, stop only that project.

For on-demand startup, keep a separate observer on the host. Install the Queuecumber binary on the host. Give the observer the Compose environment, `QC_BUILD` and `WATCH_DSN`, run `queuecumber watch labels-a --file examples/deployment/compose/compose.yaml` and verify `queuecumber watch labels-a --check-minimum 0` before removing the last replica. Keep a warm replica if the observer is unavailable.

For a single wake-up, append `--once` to the watch command. It waits for work, prints `detected_at` and `started`, then exits. Only a continuous observer refreshes the ten-second registration checked by `--check-minimum 0`.

The observer accepts a single trusted Compose file through `--file` or `COMPOSE_FILE`. You can copy the file to the host without cloning the repository. A continuously running worker needs no observer.
