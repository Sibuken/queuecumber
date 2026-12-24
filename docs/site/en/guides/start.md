# Start work safely

An order has been accepted, but the client lost the response. First decide whether you are recovering the same request or asking for new work.

## Start a workflow from the panel

Open **Catalog**, search by workflow name and select **Run** on the version you want. The dialog shows the target cluster, namespace and tenant. Manual starts require the application's manual start hook, the `runs.start` permission and an online connection.

In this catalog, select **Run** next to `warehouse.shipment.v1`. **View** opens the workflow details when manual start is unavailable.

![Catalog showing four workflows with their parameters, signals and available actions](../../assets/panel/catalog.png)

- Choose **Form** to fill in the declared input fields. Use **Add item** for a list. Leave optional fields out to keep the defaults declared in Python.
- Choose **JSON** to paste the input value directly. For example, `cloud.prepare_snapshot.v1` accepts `{"volume_id":"vol-17"}`. For a workflow that accepts a single string, enter `"box-17"` with the quotes.

Switch modes to review the same draft. If a field has the wrong type, correct the reported error before switching back to the form. **Discard JSON edits** restores the last form values. Close the dialog with **Cancel** or Escape to keep the draft while you stay in the catalog. **Start** submits immediately. If the response is lost, choose **Retry request** to reuse the original key and input.

The form follows the workflow's input type. In this example, a shipment contains a list of items and an optional note.

![Manual shipment form with one item and the optional note omitted](../../assets/panel/workflow-form.png)

The same shipment in **JSON** uses a number for `units` and a boolean for `insured`. Leave out `note` to keep its default.

![Shipment ORD-1054 with two units of BX-01 in the JSON editor](../../assets/panel/workflow-json.png)

## Recover the original run

Choose a stable key before making the first request. Use the same namespace, tenant, workflow, key and payload on retry. A conflicting payload is rejected. This example uses the [tutorial](../tutorial/first-workflow.md) handlers and a SQLAlchemy URL beginning with `postgresql+psycopg://`.

```python
from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client


async def submit(url: str, order: str) -> str:
    engine = create_async_engine(url)
    try:
        client = Client(app, "cloud", "shop", engine)
        handle = await client.start(pack, order, idempotency_key=f"pack-{order}")
        return handle.run_id
    finally:
        await engine.dispose()
```

Persist the returned ID. With a configured client, `handle = await client.get_run(run_id)` reopens the handle. Call `await handle.status()` to inspect it. A timeout in `handle.result(timeout=30)` stops the caller waiting. The workflow can still complete.

## Submit several independent orders

Use `start_many` when each order needs its own history, retries and cancellation. The PostgreSQL client submits the group in one statement. The example uses the same client and workflow as above.

```python
orders = ["BOX-17", "BOX-18"]
handles = await client.start_many(
    pack,
    orders,
    workflow_ids=[f"order/{order}" for order in orders],
    idempotency_keys=[f"pack-{order}" for order in orders],
)
for order, handle in zip(orders, handles, strict=True):
    print(order, handle.run_id)
```

Handles follow input order. If a key conflicts with an existing request, PostgreSQL rolls back all new submissions in the group. Reusing an identical request returns its original ID. Pass `session=session` to join a shared transaction. Wait for commit before using the handles. For a large import, send bounded groups and keep the keys stable across retries.

## Two databases

Use [the transactional outbox](../backend/outbox.md) when orders and workflow history live in different databases. Create `outbox = Outbox(app, "cloud", "shop")` using `from queuecumber.outbox import Outbox`. Insert the order and call `await outbox.enqueue(session, pack, order.code, key=f"pack-{order.code}")` inside the same order transaction. Return the order ID after commit. The relay records the run ID in `qc_starts.accepted` after delivery.

If the caller loses its response, check the existing order and its outbox row with the original key. A pending request can still be delivered. For a request in review, [reconcile both databases](restore.md) before resubmitting.

## Shared database

Pass `session=session` to `client.start` inside your existing SQLAlchemy transaction. A rollback removes both the order and its pending run. Wait for the result only after the transaction commits.

[Compare layouts](databases.md) or [try a SQLAlchemy transaction](../integrations/sqlalchemy.md).

## Start a deliberate rerun

Use `client.rerun` with a new key when you have decided to create a new run. Check [external effects](recovery.md) first.
