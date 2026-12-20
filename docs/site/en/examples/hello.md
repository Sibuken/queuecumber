# First workflow, retries and approval

Start with `basic.py`. It calls `activate` once with an empty history. No database or worker is needed. From the repository root, run the command below and look for `READY / BOX-17`.

```bash
uv run --locked python -m examples.hello.basic
```

## Compare the three workflows

{% list tabs %}

- basic.py

  {% code "/examples/hello/basic.py" lang="python" %}

- retry.py

  {% code "/examples/hello/retry.py" lang="python" %}

- approval.py

  {% code "/examples/hello/approval.py" lang="python" %}

{% endlist %}

For the next two examples, [set up Docker Compose](index.md). Each command starts its own worker and PostgreSQL instance.

```bash
uv run --project examples --locked python -m examples.stack retry
uv run --project examples --locked python -m examples.stack approval
```

- **retry.py** raises `TemporaryFailure` on the first attempt. The second prints `BOX-17 found on attempt 2`.
- **approval.py** sends a signal to the waiting run. Expect `BOX-17 approved`. To exercise the timeout, remove the signal and increase the client timeout to 75 seconds. The workflow expires after 60 seconds.

## Save a label in the journal

The [first workflow tutorial](../tutorial/first-workflow.md) runs the following code with a durable timer. Submit the same order twice and compare the run IDs. The Compose credentials are for the local demo only.

{% list tabs %}

- labels.py

  {% code "/examples/labels.py" lang="python" %}

- labels.compose.yaml

  {% code "/examples/labels.compose.yaml" lang="yaml" %}

{% endlist %}

[Open the introductory examples on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/hello)
