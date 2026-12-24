# Route storage events by workflow ID

A storage provider sends a webhook when a volume grows. The consumer knows the volume ID and the provider's event ID. The same volume can grow again before the provider retries the first webhook. This example runs both operations against one PostgreSQL journal and checks which event each run consumes.

## Run the example

Use the repository checkout with [journal migration V13](../backend/migrations.md), Python 3.14 or 3.15, uv and Docker Compose v2. From the repository root, run the following command. The launcher creates a temporary database and worker. The Python script simulates the provider.

```bash
uv run --project examples --locked python -m examples.stack volume-events
```

Expected output from the example

```text
First resize: 100 GiB
Retry acknowledged for the first resize
Late event rejected
Second resize: 200 GiB
```

## Follow one volume through two runs

Both starts use the same `workflow_id`, such as `volume/123`. Give each resize a different `idempotency_key` so retrying the submission cannot start an extra run. The webhook uses a separate `signal_id` that stays the same across retries of that event.

| Event | What happens |
| --- | --- |
| First confirmation, 100 GiB | `get_active_run` finds A. The sender passes A's ID as `expected_run_id`. A consumes the signal and finishes. |
| Retry of the first confirmation | B has started. A new client repeats `event-1` without a run ID. The journal returns A's original sequence. |
| A different event for A | The sender passes the original guard with `event-2`. The client raises `RunChanged` because B is active. |
| Current capacity, 200 GiB | The sender delivers `event-3` directly by volume ID. B consumes it and finishes. |

## Read the code

The worker and sender import the same `VolumeUpdated` type from the package. Its module name is part of the schema ID. The sender can deliver a signal before the worker reaches `wait_signal`.

{% list tabs %}

- __init__.py

  {% code "/examples/volume_events/__init__.py" lang="python" %}

- __main__.py

  {% code "/examples/volume_events/__main__.py" lang="python" %}

{% endlist %}

## Handle delayed events

**Capture the guard when the operation begins.** Looking up the active run when an old event arrives would give you B's ID. If the provider echoes an operation ID, you can instead include it in the address, for example `volume/123/operation/456`. Use the volume address alone for updates that apply to the current run.

Acknowledge the webhook after the signal call succeeds. If the start is still pending in an [outbox](../backend/outbox.md), retry on `ActiveRunNotFound`. Investigate `AmbiguousActiveRun` or `RunChanged` before retrying. Dropping the guard could redirect a stale event.

The [SDK reference](../reference/client.md) covers scope, authorization and receipt retention. By default a receipt becomes eligible for cleanup once its run has closed and 90 days have elapsed since acceptance. Set the retention window to cover the provider's retry period.

## Measure signal delivery

Run `make bench-workflow-signals` from the repository root with the development environment installed. The benchmark uses a disposable PostgreSQL 15 journal without a worker. It excludes 25 warmup iterations, alternates the order of the two delivery calls, and checks the number of signals and receipts. Each row below summarizes 500 client calls on the local ARM64 test host.

| Operation | Median, ms | p95, ms |
| --- | ---: | ---: |
| Send by run ID | 0.978 | 1.557 |
| Send by workflow ID | 1.054 | 1.541 |
| Retry by workflow ID | 0.467 | 0.726 |
| Look up the active run | 0.407 | 0.646 |

Sending directly by workflow ID added 0.076 ms to the median. The lookup is optional and timed separately. The [order load test](../guides/order-load.md) measures the full path with FastAPI, a worker and an external HTTP call.
