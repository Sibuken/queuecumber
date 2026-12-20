# Plan cuts for a steel order

A mill has a 12 m bar of S235 steel. Two warehouses have open requests for 8.1 m, 7.2 m and 4.8 m pieces. Taking the longest request first leaves 3.9 m unused. Can the mill fill the bar exactly?

Run each command from the repository root with Python 3.14, uv and Docker Compose v2. Each starts a fresh worker and disposable PostgreSQL databases.

## 1. Read pending orders concurrently

```sh
uv run --project examples --locked python -m examples.stack io
# Pending S235 cuts (mm): [8100, 7200, 4800]
```

[io_bound.py](io_bound.py) runs two independent PostgreSQL queries in one async activity. Each query owns its connection. A task group limits the fan-out to two warehouses, and results are combined in warehouse order. The [seed data](demo.py) also includes a different steel grade and a completed order. Neither should appear in the result.

These independent reads can see different commits. For a consistent inventory snapshot, read both locations in a single transaction with suitable isolation.

## 2. Optimize a fixed batch

```sh
uv run --project examples --locked python -m examples.stack cpu
# Offline plan (mm): [7200, 4800]
```

[cpu_bound.py](cpu_bound.py) runs a synchronous activity in the isolated process pool. It finds the largest attainable sum up to the bar length. The descending loop considers each request at most once, even when lengths repeat. The algorithm uses memory proportional to the bar length and time proportional to the number of requests times that length. Inputs are limited to 100 pieces and 12,000 mm. Lengths include the saw allowance.

Try changing the list in [demo.py](demo.py) and updating the expected result. The sample is deliberately small. It demonstrates routing and correctness, without measuring CPU saturation.

## 3. Combine both steps

```sh
uv run --project examples --locked python -m examples.stack mixed
# Live plan (mm): [7200, 4800] Unused (mm): 0
# Recorded steps: [('s1', 'async_io'), ('s2', 'isolated')]
```

[mixed.py](mixed.py) passes the recorded read result to the optimizer. The workflow itself performs neither SQL nor the search. After a successful run the launcher checks the pools recorded in the journal. See [compose.yaml](../compose.yaml) for worker capacity.

This is a proposal. Before reserving real stock, recheck availability and commit the reservation with a stable operation key. Use the [order example](../fastapi_sqlalchemy/README.md) to explore idempotent writes.
