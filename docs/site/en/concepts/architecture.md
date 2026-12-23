# How Queuecumber runs an order

An API accepts an order while a warehouse worker is offline. The API can return the run ID as soon as the start transaction commits. PostgreSQL keeps the work queued until a worker can take it.

## Architecture at a glance

Read the middle row from left to right. **Application** submits work to **PostgreSQL**. The **Rust Worker** claims commands and sends them to **Python Executors**. The worker writes outcomes back to the journal. This is the path a single order takes when the application and journal share a database.

[![The Python client and Rust worker share a PostgreSQL journal. The worker runs handlers in Python child processes.](../../assets/architecture.svg){inline=false}](../../assets/architecture.svg)

[Open the full-size architecture diagram](../../assets/architecture.svg)

The top row shows how operators [inspect runs](../guides/inspect.md) and [monitor workers](../observability/metrics.md). The application can start a workflow even when the management gateway is offline.

The right column shows two independent options. A [relay](../backend/outbox.md) delivers requests from a separate application database. If you scale workers down to zero, use `queuecumber watch` with [Docker Compose](../deployment/compose.md) or KEDA with [Kubernetes](../deployment/kubernetes.md).

## Follow one order

![From order submission to the Python executor](../../assets/flows/architecture-en.svg)

1. A Python **client** uses a [SQLAlchemy session](../integrations/sqlalchemy.md) to commit an order and start a **run**, one execution of a workflow, in the same transaction. A namespace and tenant scope the request. Your application checks which callers may use that scope.
2. PostgreSQL stores the history, pending commands, timers and leases in the `queuecumber` schema. The migration command also publishes handler definitions. PostgreSQL handles the queue. You can run the management UI separately.
3. A Rust **worker** listens for changes and scans for eligible work on its queue. A free **slot** lets it claim an attempt for a compatible build. A lease limits how long that claim remains valid.
4. A Python **workflow** decides what to do next. An **activity** performs a lookup or sends a request. Each runs in a [process pool](../guides/pools.md). The worker commits outcomes to PostgreSQL.
5. The client can reconnect with the run ID. The management API and UI let operators [inspect attempts](../guides/inspect.md) independently of the caller.

## Which parts must share state?

Workers can run on different machines. They need access to the same journal and compatible handler registrations. A connection pool belongs to one executor process. Pass serializable values such as an order ID between steps. Open database and Redis connections [inside the executor](../integrations/redis.md).

If orders live in a [separate database](../guides/databases.md), the API commits the order and an outbox entry together. A relay then delivers the start request to the journal. The API can return an order ID before a run ID exists.

Next, [follow a timer through replay](execution.md) and [check delivery guarantees](guarantees.md).

See [the client backend](../backend/client.md) for the boundary between the Python SDK and the journal.
