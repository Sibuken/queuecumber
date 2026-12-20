# Queuecumber examples

[Русский](README.ru.md)

Start in the repository root with Python 3.14 and uv. Try a single deterministic workflow locally.

```sh
uv run --locked python -m examples.hello.basic
# READY / BOX-17
```

[Basic](hello/basic.py) calls `activate` with an empty history. It needs only the Python SDK. It does not persist a run or execute activities.

## Pick a scenario

For the remaining commands use Docker Compose v2 on Linux or macOS. The first run builds the Rust worker. The [launcher](stack.py) creates a unique Compose project with temporary PostgreSQL 15 databases, binds ports on localhost and removes the project on exit. Logs stay in the printed directory under `reports/`. Run from the repository root.

```sh
uv sync --project examples --locked
examples/.venv/bin/python -m examples.stack retry
examples/.venv/bin/python -m examples.stack approval
examples/.venv/bin/python -m examples.stack orders
```

| Example | What to look for |
| --- | --- |
| [Retry](hello/retry.py) | A read fails with TemporaryFailure on attempt 1. The second attempt returns `BOX-17 found on attempt 2`. |
| [Approval](hello/approval.py) | A manager sends a signal with a stable ID. Remove the signal and increase the client timeout above 60 seconds to observe expiry. |
| [FastAPI and SQLAlchemy](fastapi_sqlalchemy/api.py) | An order and a request to start a workflow share one transaction. |
| [Moving from Prefect](from_prefect/README.md) | Compare a flow and workflow using the same domain types and carrier call. |
| [HTTP benchmark](benchmark/README.md) | Compare elapsed time through FastAPI, Prefect and Queuecumber. |

## Submit an order

Keep `orders` running. Open the printed Swagger URL or set BASE in a second terminal to its origin, without `/docs`.

```sh
curl -i "$BASE/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$BASE/orders/BOX-17"
```

Try the same POST twice. Both return 202 and share one request key. Change the quantity to 12 to get 409. GET shows delivery to the journal. `pending` awaits the relay, `accepted` includes the run ID and `review` needs operator attention. Acceptance alone says nothing about whether [packing](fastapi_sqlalchemy/workflows.py) has finished. The [integration check](stack.py) reads the run result and expects two boxes. Ctrl+C removes the temporary databases.

The API writes only to the orders database. The relay reads its `qc_starts` table and starts the workflow in the separate journal database. Keep external effects in activities. For a real API add authentication and manage business schema changes through your own migrations.

## Explore further

[Application](application.py) holds the shared client setup. [Catalog](catalog.py) imports worker handlers without FastAPI or Prefect. The separate [lock](uv.lock) keeps example packages out of the SDK. With the root development environment installed by `uv sync --locked`, run `make test-examples` for type checks, rollback, duplicate delivery requests, result checks and an HTTP smoke test.

See [labels](labels.py) for the documentation tutorial, [snapshots](snapshot/__init__.py), [batch processing](vm_batch/__init__.py) and [scheduling](scheduler/__init__.py) for larger workflows. [Lab](lab/) contains fixtures for the project's acceptance tests.
