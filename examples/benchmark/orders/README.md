# Background order processing under load

See the [measured comparison](../../../docs/site/en/guides/order-load.md), [original comparison](results.json), [Queuecumber repeat](queuecumber-results.json) and [process scaling data](scale-results.json).

Run from the repository root with Python 3.14, uv and Docker Compose v2 on a local Docker context with a Unix socket. Use a disposable machine with enough space for the images and PostgreSQL volumes. All published ports bind to localhost. The resource sampler reads only the benchmark containers through the host Docker API.

```sh
make bench-orders
# Repeat only the Queuecumber side with the same slots and two warmup orders
make bench-orders BENCH_ARGS="--queuecumber-only"
# Short functional check
make bench-orders BENCH_ARGS="--count 10 --batch 5 --concurrency 4 --repeats 1"
```

[FastAPI](api.py) commits the orders, submits a single durable run per request and returns HTTP 202 after the orchestrator acknowledges submission. The single-order client sends one item in the array. The batch client sends ten. The two commits are independent. If the API crashes between them, the request can be stranded. For reliable production submission see the [transactional outbox example](../../fastapi_sqlalchemy/README.md).

- The [Queuecumber workflow](workflow.py) schedules an async activity on a separate worker with two async slots.
- The [Prefect deployment](deployment.py) runs on a separate Process worker. Its limit is two flows and it polls the server every 100 ms. Each subprocess runs an uncached task.
- Both call the [same implementation](jobs.py). It reads the saved quantities, issues one HTTP POST per order to the [carrier](carrier.py), waits for a quote and commits the price and `quoted` status together. A batch performs the calls concurrently. This allows up to 20 outstanding carrier calls for batches of ten and two for singles.
- The carrier runs in its own container. It waits 100 ms per request by default. Change the simulated service time with `--delay-ms`.

The [driver](run.py) warms up each backend with two orders. It runs each of the four cases three times with 400 orders and at most 12 outstanding HTTP submissions. The order of the engines alternates. A new request can start as soon as another returns 202. Each case drains before the next case starts.

## Verify the results

The command prints the report directory. Replace the path below with that directory.

```sh
uv run --project examples --locked python -m examples.benchmark.orders.report reports/qcordersYOUR_RUN
```

The [report](report.py) rejects incomplete runs, missing or duplicate IDs and discrepancies between the raw rounds and summary. The driver requires every orchestrator run to succeed. It checks every price, status and carrier call count. Each raw round includes HTTP samples, committed rows and [container measurements](resources.py). Percentiles pool observations across rounds. Throughput divides the number of orders by the sum of burst durations, from the database clock immediately before sending requests to the last status commit. Latency from insertion to commit uses PostgreSQL timestamps on the orders database. HTTP latency uses the client monotonic clock.

CPU time includes all processes in the active containers, including the Prefect subprocesses. The driver samples memory every 500 ms plus Docker API overhead, subtracts inactive file pages and reports the largest observed simultaneous total. The resource window ends one second after every workflow reaches its terminal state. The client, Docker daemon and inactive backend are excluded. Look at each service separately in the component breakdown. PostgreSQL shared buffers and cache growth can affect memory results.

## Scale the activity pool inside one worker

```sh
make bench-orders-scale
# Or choose a single pool size
make bench-orders BENCH_ARGS="--processes 4"
```

These runs submit only to Queuecumber. Each pool size gets fresh databases, a single Rust worker container, one workflow process and one isolated process. Only the number of Python processes serving the `async_io` pool changes (1, 2, 4 or 8). The launcher writes the Compose override in the report directory and checks the registered slots. Sixteen warmup orders are excluded. Both the single and batch scenarios use the same workload as the comparison. Both `--processes` and `--queuecumber-only` skip Prefect Server, its database and its Process worker. The API rejects Prefect requests before saving orders in these modes.

The report counts distinct PIDs that committed prices. Compare `orders_by_process` with the configured capacity and `components.worker` with the full stack totals. Increasing concurrency can raise PostgreSQL costs and memory use without a proportional improvement in throughput.

## Compare layouts with eight slots

Use `--slots-per-process` to change concurrency within each async executor. The total must fit the 16-slot pool limit. The benchmark checks the advertised capacity before submitting work and records processes and slots separately. To repeat [the recorded trials](slot-results.json), run the following from the repository root.

```sh
for n in 8 4 2 1; do
    make bench-orders BENCH_ARGS="--processes $n --slots-per-process $((8 / n)) --count 200 --repeats 2"
done
```

These trials use fixed layouts to compare memory and throughput. They do not measure adjustments during a running workload.
