# Import and attach disks from two RabbitMQ regions

Two storage providers both call their disk `d-7`. East sends an object, west sends a JSON string inside a wrapper. Both can call the first event `evt-91`. The application starts an attachment workflow in each region and waits for a typed `DiskReady` signal. The worker consumes both queues with one definition with two rules.

## Run the example

Use a checkout containing migration V18, Python 3.14 or 3.15, uv and Docker Compose v2. Building from source needs the repository's Rust toolchain. With a matching prebuilt wheel installed with the `postgres` extra, run the Python module directly. From the repository root the source command is

```bash
uv run --locked --extra postgres python -m examples.managed_subscriptions
```

The launcher creates PostgreSQL, two RabbitMQ nodes, durable queues and a dead-letter route. It binds random loopback ports and starts a combined worker. Expect these five lines in the application output.

```text
east reader ready
west reader ready
east d-8 imported once from two distinct events
east d-7 attached
west d-7 attached
```

The app checks `validate(...).published` before each upsert. A worker can still be starting. After the write, `wait_running` confirms the reader has connected at the requested revision.

## Why three deliveries create two runs and one disk

The lab publishes `disk.discovered` for `d-8` with IDs `first`, `first`, `second`. No workflow is waiting. The start rule sends the trusted region, project and disk to `disks.import`. The repeated ID confirms the first run. The second ID starts another run for the same disk.

Each run calls an activity that checks the project against a simulated read-only provider backed by `public.provider_disks`. A unique key on `(region, disk)` in `public.inventory` protects against concurrent imports and activity retries. These demo tables belong to the application. In production, use a provider API and a restricted application database connection.

The launcher stops the worker and removes the temporary services and volumes on exit. The local credential files and plaintext exception only apply to this disposable project.

## Trace one confirmation

1. The application installs the `east` instance and waits until its applied revision matches the registry commit. It repeats that step for `west`.
2. The SDK starts a workflow at `disk/east/d-7`. The simulated provider echoes that run ID in `operation`. The worker passes it as the guard. A delayed confirmation cannot finish a later attachment.
3. The native reader normalizes the message and commits the signal. The journal stores `["east","evt-91"]`. Only then does the reader send the individual AMQP acknowledgement.
4. The application removes the east binding after the workflow completes. West still receives its event at `disk/west/d-7`, with ID `["west","evt-91"]`.

## Read the source

Start with the declaration and client. The lab provisions the infrastructure and simulates the providers using the management HTTP API. The readers use AMQP.

{% list tabs %}

- __init__.py

  {% code "/examples/managed_subscriptions/__init__.py" lang="python" %}

- __main__.py

  {% code "/examples/managed_subscriptions/__main__.py" lang="python" %}

- lab.py

  {% code "/examples/managed_subscriptions/lab.py" lang="python" %}

- compose.yaml

  {% code "/examples/managed_subscriptions/compose.yaml" lang="yaml" %}

{% endlist %}

To adapt this to a service, follow the [subscription reference](../reference/subscriptions.md) and [worker operations guide](../deployment/subscriptions.md). If an existing webhook already owns event delivery, use [direct SDK signals](volume-events.md).
