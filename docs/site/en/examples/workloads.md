# Combine I/O and CPU work

Two warehouses need steel pieces of 8,100, 7,200 and 4,800 mm. A bar measures 12,000 mm. Taking the longest request first would leave 3,900 mm unused.

```bash
uv run --project examples --locked python -m examples.stack mixed
```

Expect `[7200, 4800]` and zero waste. Check the recorded pools for steps `s1` and `s2`. To run just one step, replace `mixed` with `io` or `cpu`.

| File | What to look for |
| --- | --- |
| `mixed.py` | The workflow passes the recorded read result to the optimizer. |
| `io_bound.py` | Two concurrent PostgreSQL reads use separate connections in the `async_io` pool. |
| `cpu_bound.py` | A synchronous activity in the `isolated` pool uses each request at most once. |
| `demo.py` | Sample data and checks for all three modes. |

{% list tabs %}

- mixed.py

  {% code "/examples/workloads/mixed.py" lang="python" %}

- io_bound.py

  {% code "/examples/workloads/io_bound.py" lang="python" %}

- cpu_bound.py

  {% code "/examples/workloads/cpu_bound.py" lang="python" %}

- demo.py

  {% code "/examples/workloads/demo.py" lang="python" %}

{% endlist %}

The plan does not reserve stock. Recheck availability before committing a reservation.

[Choose execution pools](../guides/pools.md) · [Source on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/workloads)
