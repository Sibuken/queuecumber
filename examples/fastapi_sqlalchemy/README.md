# Accept an order and prepare a packing slip

A customer orders 11 units. A box holds 10. The warehouse needs one packing slip for two boxes, even if the customer resends the order after a network timeout.

## Submit the order

From the repository root with Python 3.14, uv and Docker Compose v2, run the following command and keep the terminal open.

```sh
uv run --project examples --locked python -m examples.stack orders
```

Open the printed Swagger URL or set `BASE` in a second terminal to its origin, leaving off `/docs`. Replace the port below with the one from your terminal.

```sh
BASE=http://127.0.0.1:8000
curl -i "$BASE/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$BASE/orders/BOX-17"
```

POST returns 202 and a status URL. Repeat GET until `boxes` is 2. The response includes a unique run ID.

```json
{"order_id":"BOX-17","delivery":"accepted","run_id":"<run ID>","boxes":2}
```

Delivery describes the request to start a workflow. While the relay is working, you may see `pending`. An accepted request has a run ID and can still have `boxes: null`. A value of `review` requires [operator attention](../../docs/site/en/guides/recovery.md).

## Try a duplicate

Send the same POST again. You get 202 with the same status URL. Change the quantity for that ID to 12 and the API returns 409. GET still shows the original result.

## Follow the transaction

1. [api.py](api.py) commits the order and its outbox request in one SQLAlchemy transaction. A rejected outbox insert rolls back the order.
2. The [relay](../compose.yaml) reads the outbox in the orders database and starts the workflow in the separate journal database. The stable request key identifies retries.
3. [workflows.py](workflows.py) calculates the box count in an activity. The order ID is the primary key of [packing_slips](storage.py), so retrying the write after a crash cannot produce a second slip.
4. GET reads the delivery state and slip from the orders database. The HTTP handler needs no connection to the workflow journal.

Press Ctrl+C to remove both databases. The example creates tables at startup and uses local credentials. Supply your own migrations, authentication and least-privilege database roles for a deployed service.
