# FastAPI shipment comparison

70 requests per route x 3 repeats, concurrency 1, simulated I/O 10 ms, sustained 20.0 s/route. Two warmups excluded. Batch req/s is completions over active batch seconds only; sustained req/s counts completions inside the window.

Milliseconds, p50 / p95 / p99.

| Route | To start | Work | To finish | HTTP | Batch req/s | Sustained req/s | Peak RAM (MiB) |
|---|---|---|---|---|---|---|---|
| prefect_warm | 42.267 / 49.889 / 54.907 | 10.084 / 10.165 / 10.187 | 52.366 / 60.005 / 64.989 | 73.913 / 88.167 / 96.9 | 13.355 | 13.95 | 376.13 |
| prefect | 1228.851 / 1296.512 / 1331.25 | 10.087 / 11.236 / 11.88 | 1238.932 / 1306.608 / 1341.335 | 1290.924 / 1363.032 / 1411.653 | 0.77 | 0.65 | 628.33 |
| queuecumber | 28.598 / 40.16 / 50.179 | 10.087 / 10.112 / 10.147 | 39.178 / 50.264 / 60.264 | 62.263 / 73.226 / 91.154 | 15.713 | 16.45 | 243.64 |
| temporal | 61.204 / 74.353 / 91.754 | 10.091 / 10.115 / 10.129 | 71.291 / 84.437 / 101.843 | 112.626 / 136.15 / 155.073 | 8.72 | 8.5 | 442.55 |

prefect_warm runs the Prefect flow/task in the API process (engine overhead without subprocess cold start). prefect uses a deployment, a Process worker and a local server. Queuecumber uses a separate pre-warmed worker and adaptive result polling (5 ms fast / 50 ms slow). temporal uses a PostgreSQL-backed Temporal server and a separate worker process.
Peak RAM excludes the shared FastAPI process (~198.8 MiB); full per-component breakdown is in benchmark.json.
Docker clock uncertainty estimate ±0.020 ms. See benchmark.json for versions.
