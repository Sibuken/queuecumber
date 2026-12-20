# Pack an order with FastAPI and SQLAlchemy

Each box holds ten items. Submit eleven items for order `BOX-17` and expect two boxes, even when the customer submits the order twice.

```bash
uv run --project examples --locked python -m examples.stack orders
```

Open the printed Swagger URL. Send `POST /orders` with the following body, then call `GET /orders/BOX-17` until `boxes` is `2`.

```json
{"order_id":"BOX-17","units":11}
```

Repeat the POST. The status URL stays the same. Change `units` to `12` for the same ID and expect HTTP 409. Stop the example with Ctrl+C.

## Follow the write

In `api.py`, find the order insert and [outbox](../backend/outbox.md) write inside one transaction. The [relay](stack.md) delivers the start to a separate database. In `workflows.py`, see how the activity handles a duplicate packing slip. Check the primary key in `storage.py`.

{% list tabs %}

- api.py

  {% code "/examples/fastapi_sqlalchemy/api.py" lang="python" %}

- workflows.py

  {% code "/examples/fastapi_sqlalchemy/workflows.py" lang="python" %}

- storage.py

  {% code "/examples/fastapi_sqlalchemy/storage.py" lang="python" %}

{% endlist %}

[Step-by-step HTTP requests](../integrations/fastapi.md) · [Source on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/fastapi_sqlalchemy)
