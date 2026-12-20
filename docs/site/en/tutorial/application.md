# Build an order service from an empty directory

A warehouse packs ten items per box. Build an API that accepts eleven items, returns a tracking URL and leaves a worker to calculate the two boxes. Stop the worker and check that the next order survives. You need Git, Docker Compose v2 with `--wait`, curl and a free local port 8000.

## 1. Create a Python package

```bash
mkdir warehouse
cd warehouse
git clone --depth 1 https://github.com/Sibuken/queuecumber.git runtime
mkdir dispatch
touch dispatch/__init__.py
echo runtime > .dockerignore
```

Run the remaining commands in `warehouse/`. The checkout supplies the Rust worker and matching Python SDK. Keep your application in `dispatch/`. You can also copy the finished files from `runtime/docs/site/assets/warehouse/` if the checkout includes the tutorial.

| File | Responsibility |
| --- | --- |
| `dispatch/models.py` | Stable input types shared by client and worker |
| `dispatch/activities.py` | Application registry and work that can be retried |
| `dispatch/workflows.py` | Order of steps and entry point for the worker |
| `dispatch/api.py` | HTTP validation, database pool and transaction boundary |

## 2. Register the handlers

Save each tab under the corresponding filename in `dispatch/`. Importing `dispatch.workflows` registers both handlers on one `App`. The worker does not need to import the web server. The two-second timer gives you time to see the order waiting. The synchronous calculation runs in the isolated pool.

{% list tabs %}

- models.py

  {% code "/assets/warehouse/dispatch/models.py" lang="python" %}

- activities.py

  {% code "/assets/warehouse/dispatch/activities.py" lang="python" %}

- workflows.py

  {% code "/assets/warehouse/dispatch/workflows.py" lang="python" %}

{% endlist %}

## 3. Commit the order and start together

Save `schema.sql` in the project root. PostgreSQL runs it when initializing an empty data directory. Queuecumber installs its own journal separately.

{% code "/assets/warehouse/schema.sql" lang="sql" %}

In `dispatch/api.py`, lock the order row while deciding whether to start a run. A second request with the same quantity reads the saved ID. A changed quantity returns 409. An exception while starting the workflow rolls back the order too. Use [outbox delivery](../backend/outbox.md) when the order and journal live in different databases.

{% code "/assets/warehouse/dispatch/api.py" lang="python" %}

## 4. Start the stack

Save both files next to `schema.sql`. The migration and worker must use `dispatch.workflows:app` and the same build. The API can start as soon as the schema is ready. The credentials and unauthenticated HTTP endpoint are for this local exercise only.

{% list tabs %}

- Dockerfile

  {% code "/assets/warehouse/Dockerfile" lang="dockerfile" %}

- compose.yaml

  {% code "/assets/warehouse/compose.yaml" lang="yaml" %}

{% endlist %}

```bash
docker build -t dispatch-base:local runtime
docker build -t dispatch:local .
docker compose up -d --wait worker api
docker compose ps -a
```

Check that `migrate` exited with code 0 and `worker` is healthy. Wait for the API startup message in `docker compose logs api`.

## 5. Submit an order and simulate downtime

```bash
base=http://127.0.0.1:8000
curl -i "$base/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$base/orders/BOX-17"
```

Repeat GET until you see `{"state":"SUCCEEDED","boxes":2}`. Repeat POST to verify the same run ID, then change 11 to 12 and check for HTTP 409. Now stop only the worker.

```bash
docker compose stop worker
curl -i "$base/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-18","units":21}'
curl "$base/orders/BOX-18"
docker compose start worker
curl "$base/orders/BOX-18"
```

Expect `QUEUED` while the worker is down. Poll the same URL after startup until it reports three boxes. Check the [run states](../concepts/lifecycle.md) for other outcomes. When you have finished, `docker compose down -v` removes this project's containers and disposable database.

## 6. Deploy your application

1. Run the [PostgreSQL integration tests](../guides/testing-postgres.md) against your handlers. Pin the runtime revision and lock the web dependencies. Publish one immutable image containing the package.
2. Move `schema.sql` into application migrations. Supply separate credentials and authenticate the order endpoints. Check each caller's right to read the requested order. Replace the fixed `shop` tenant with the authorized tenant and include it in the order key and queries.
3. Run `queuecumber db migrate` once with the image and catalog above. Deploy the API separately from the [Compose](../deployment/compose.md) or [Kubernetes](../deployment/kubernetes.md) workers. Set the worker module to `dispatch.workflows:app`. Verify [readiness, capacity and rollback](../deployment/production.md) with a test order before routing traffic.
