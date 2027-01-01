# Import and attach disks in two regions

Use a checkout with journal V18, Python 3.14 or 3.15 and Docker Compose v2. From the repository root, run

```sh
uv run --locked --extra postgres python -m examples.managed_subscriptions
```

The example starts PostgreSQL and two RabbitMQ brokers on random loopback ports. One worker consumes both providers. East sends JSON directly. West sends a JSON string inside a wrapper. Each region uses disk `d-7` and event `evt-91`. The output ends with

```text
east d-8 imported once from two distinct events
east d-7 attached
west d-7 attached
```

Before each upsert the application checks that the active build contains the exact definition. A worker can still be starting when `validate` returns. The example uses `wait_running` after the write to verify the applied revision.

## Why three deliveries create two runs and one disk

The lab publishes `disk.discovered` for `d-8` with IDs `first`, `first`, `second`. No workflow is waiting. The start rule sends the trusted region, project and disk to `disks.import`. The repeated ID confirms the first run. The second ID starts another run for the same disk.

Each run calls an activity that checks the project against a simulated read-only provider backed by `public.provider_disks`. A unique key on `(region, disk)` in `public.inventory` protects against concurrent imports and activity retries. These demo tables belong to the application. In production, use a provider API and a restricted application database connection.

Read [the workflows and routing rules](__init__.py), [the management client](__main__.py) and [the lab](lab.py) in that order. The lab provisions durable queues, a dead-letter route and a temporary worker policy. The two providers use the management API only for this simulation. The worker uses AMQP. The loopback plaintext exception is for this disposable lab only. Use TLS and separate service roles outside it.

From a checkout, uv may build the native binary. To use a matching prebuilt wheel, install it with the `postgres` extra in an isolated environment, copy the examples package outside the checkout and run `python -m examples.managed_subscriptions` there.
