# Move a carrier lookup from Prefect

```bash
uv run --project examples --locked python -m examples.stack migrate
```

Expect `GROUND / BOX-17` twice. Compare the Prefect flow in `before.py` with the Queuecumber workflow in `after.py`. Both call the same simulated carrier in `job.py`. Notice where the client supplies the request key and waits for the result.

{% list tabs %}

- before.py

  {% code "/examples/from_prefect/before.py" lang="python" %}

- after.py

  {% code "/examples/from_prefect/after.py" lang="python" %}

- job.py

  {% code "/examples/from_prefect/job.py" lang="python" %}

{% endlist %}

This example compares the returned labels. To measure latency with a separate Prefect Process worker, run the [HTTP benchmark](benchmark.md).

[Plan a migration](../integrations/prefect.md) · [Source on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/from_prefect)
