# How Queuecumber runs an order

An API accepts an order while a warehouse worker is offline. The order can wait in PostgreSQL until an executor becomes available. The API can return the run ID as soon as the start transaction commits.

```text
FastAPI / Python client ──▶ PostgreSQL ◀── Management API ◀── UI / CLI
                                ▲
                       commands │ history
                                ▼
                          Rust worker
                         /           \
               Python workflow    Python activity ──▶ Redis / HTTP
```

![From order submission to the Python executor](../../assets/flows/architecture-en.svg)

## Follow the arrows

1. A Python **client** uses a SQLAlchemy engine to start a **run**, one execution of a workflow. A namespace and tenant scope the request. Your application checks which callers may use that scope.
2. PostgreSQL stores the history, pending commands, timers and leases in the `queuecumber` schema. The migration command also publishes handler definitions. PostgreSQL handles the queue. You can run the management UI separately.
3. A Rust **worker** listens for changes and scans for eligible work on its queue. A free **slot** lets it claim an attempt for a compatible build. A lease limits how long that claim remains valid.
4. A Python **workflow** decides what to do next. An **activity** performs a lookup or sends a request. Each runs in a [process pool](../guides/pools.md). The worker commits outcomes to PostgreSQL.
5. The client can reconnect with the run ID. The management API and UI let operators [inspect attempts](../guides/inspect.md) independently of the caller.

## Which parts must share state?

Workers can run on different machines. They need access to the same journal and compatible handler registrations. A connection pool belongs to one executor process. Pass serializable values such as an order ID between steps. Open database and Redis connections [inside the executor](../integrations/redis.md).

If orders live in a [separate database](../guides/databases.md), the API commits the order and an outbox entry together. A relay then delivers the start request to the journal. The API can return an order ID before a run ID exists.

Next, [follow a timer through replay](execution.md) and [check delivery guarantees](guarantees.md).

See [the client backend](../backend/client.md) for the boundary between the Python SDK and the journal.
