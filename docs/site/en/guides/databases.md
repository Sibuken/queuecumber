# Choose a PostgreSQL layout

Start with the [PostgreSQL client](../backend/client.md). Use [journal migrations](../backend/migrations.md) for workflow data and your application migrations for orders. With separate databases, install the [transactional outbox](../backend/outbox.md) in the orders database.

Decide whether an order and a workflow start must commit together and who can connect to each database. The worker stores its journal in the `queuecumber` schema. The same layouts work on a host, in Compose and on Kubernetes.

| Layout | Business tables | Queuecumber tables | Start mechanism |
| --- | --- | --- | --- |
| One database, default application schema | `public.orders` | `queuecumber.*` | `client.start(session=session, …)` |
| One database, named application schemas | `shop.orders`, `billing.charges` | `queuecumber.*` | Same transaction across schemas |
| Two databases | `orders` and `qc_starts` in the application database | `queuecumber.*` in the journal database | `enqueue` and a relay |

## One database

Run `queuecumber db migrate` against the application database using a migration role. Supply the trusted module path in `QUEUECUMBER_APP`. Run your own migrations for orders. Use [one SQLAlchemy session](../integrations/sqlalchemy.md). A failed start can roll back the order.

## Separate schemas in one database

Create `shop` with an application owner. Have application migrations create `shop.orders`. For SQLAlchemy Core, set `schema="shop"` on the table or use `MetaData(schema="shop")`. Qualify names in raw SQL. Grant the application login usage on both schemas and only the operations it needs. Review who can create objects on its search path.

Verify the connection with an application login. Expect both relation columns to resolve to table names.

```sql
SELECT current_database(), current_user,
       to_regclass('shop.orders'), to_regclass('queuecumber.runs');
```

The journal schema has a fixed name. Changing `search_path` does not install a second journal. Database roles and tenant authorization have separate responsibilities.

## Separate databases

```text
API ──▶ orders database                  journal database
        orders + qc_starts ─── relay ──▶ queuecumber.* ◀── worker
```

1. Set `QUEUECUMBER_LISTEN_DSN` to the journal and run `queuecumber db migrate` with the app and build configured.
2. Set `QUEUECUMBER_OUTBOX_DSN` to the orders database and run `queuecumber outbox migrate` there. This adds `qc_starts` and its index. Keep the two installation targets distinct.
3. In the orders transaction, [enqueue a start](start.md). Give the relay the orders DSN and a journal `QUEUECUMBER_DSN`. Run `queuecumber outbox relay --watch` under supervision.
4. Check `queuecumber outbox status`. If delivery stops, orders can still commit. Investigate increasing lag and reconcile requests in review before retrying.

In a test environment, stop just the relay. The [order API](../integrations/fastapi.md) should show `pending`. Restart it and check the same order for a run ID. This tests delivery without assuming a cross-database transaction.

## Pooling

Worker queries can go through transaction-mode PgBouncer via `QUEUECUMBER_DSN`. Keep `QUEUECUMBER_LISTEN_DSN` on a direct session to the same journal for `LISTEN`. Reserve direct connections for migrations and monitoring. Include both paths in the [capacity calculation](../deployment/scaling.md).
