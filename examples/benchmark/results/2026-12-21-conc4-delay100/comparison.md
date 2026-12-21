# FastAPI shipment comparison

48 requests per route x 3 repeats, concurrency 4, simulated I/O 100 ms, sustained 15.0 s/route. Two warmups excluded. Batch req/s is completions over active batch seconds only; sustained req/s counts completions inside the window.

Milliseconds, p50 / p95 / p99.

| Route | To start | Work | To finish | HTTP | Batch req/s | Sustained req/s | Peak RAM (MiB) |
|---|---|---|---|---|---|---|---|
| prefect_warm | 100.577 / 122.251 / 135.979 | 100.623 / 101.713 / 101.982 | 200.828 / 222.519 / 236.211 | 222.546 / 244.331 / 258.21 | 16.904 | 21.2 | 362.79 |
| prefect | 1474.75 / 1589.048 / 1620.584 | 100.157 / 100.175 / 100.23 | 1574.912 / 1689.207 / 1720.727 | 1645.448 / 1751.113 / 1779.608 | 2.361 | 2.333 | 910.94 |
| queuecumber | 53.606 / 68.658 / 83.232 | 100.553 / 100.592 / 100.627 | 154.125 / 169.142 / 183.687 | 190.447 / 212.517 / 224.555 | 19.883 | 22.133 | 625.71 |
| temporal | 135.653 / 197.98 / 240.18 | 100.626 / 101.687 / 101.948 | 236.693 / 298.991 / 340.605 | 310.169 / 376.796 / 421.441 | 11.406 | 13.4 | 364.43 |

prefect_warm runs the Prefect flow/task in the API process (engine overhead without subprocess cold start). prefect uses a deployment, a Process worker and a local server. Queuecumber uses a separate pre-warmed worker and adaptive result polling (5 ms fast / 50 ms slow). temporal uses a PostgreSQL-backed Temporal server and a separate worker process.
Peak RAM excludes the shared FastAPI process (~203.2 MiB); full per-component breakdown is in benchmark.json.
Docker clock uncertainty estimate ±0.019 ms. See benchmark.json for versions.
