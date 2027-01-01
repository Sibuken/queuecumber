# Attach disks in two regions

Use Python 3.14 or 3.15 and Docker Compose v2. From the repository root, run

```sh
uv run --locked --extra postgres python -m examples.managed_subscriptions
```

The example starts PostgreSQL and two RabbitMQ brokers on random loopback ports. One worker consumes both providers. East sends JSON directly. West sends a JSON string inside a wrapper. Each region uses disk `d-7` and event `evt-91`. The output ends with

```text
east d-7 attached
west d-7 attached
```

Read [the workflow and routing rule](__init__.py), [the management client](__main__.py) and [the lab](lab.py) in that order. The lab provisions durable queues, a dead-letter route and a temporary worker policy. The two providers use the management API only for this simulation. The worker uses AMQP. The loopback plaintext exception is for this disposable lab only. Use TLS and separate service roles outside it.

From a checkout, uv may build the native binary. To use a matching prebuilt wheel, install it with the `postgres` extra in an isolated environment, copy the examples package outside the checkout and run `python -m examples.managed_subscriptions` there.
