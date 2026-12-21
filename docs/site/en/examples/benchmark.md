# Compare HTTP request latency

How long does a client wait for a carrier quote? Run the benchmark on an idle host with [the example prerequisites](index.md). Each FastAPI endpoint waits for the same [carrier lookup](prefect.md).

```bash
make bench-examples
```

| Route | Where the lookup runs |
| --- | --- |
| `/run/prefect_warm` | Prefect flow/task inside the API process, backed by a Prefect server and PostgreSQL |
| `/run/prefect` | On a separate Prefect Process worker connected to a Prefect server |
| `/run/queuecumber` | On a Queuecumber worker connected to PostgreSQL |
| `/run/temporal` | On a Temporal worker connected to a PostgreSQL-backed Temporal server |

Read `api.py` for the endpoints, `run.py` for the request sequence and `stats.py` for the latency percentiles.

{% list tabs %}

- api.py

  {% code "/examples/benchmark/api.py" lang="python" %}

- run.py

  {% code "/examples/benchmark/run.py" lang="python" %}

- stats.py

  {% code "/examples/benchmark/stats.py" lang="python" %}

{% endlist %}

Open `comparison.md` in the printed report directory. Compare `start_ms` with `work_ms` and `http_ms` in `samples.jsonl` to separate time spent waiting for work to start from time in the handler and the full round trip.

[Benchmark source and results on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/benchmark) · [Feature comparison](../concepts/comparison.md)
