# Follow an attempt through logs and traces

A single order can have several attempts. Use `run_id` to find the order's history, `attempt_id` to filter its log entries and `trace_id` to open a trace for one attempt. A retry gets a new trace and can link to the previous attempt.

The Python executor redacts messages and attaches attempt metadata. Separate channels carry log batches and spans to the Rust worker. It writes logs to the journal and sends spans to the collector. Keep the worker binary and Python executor on matching versions.

## 1. Add a message inside an activity

In the [label tutorial](../tutorial/first-workflow.md), replace the existing `label` definition in `examples/labels.py` with this one. Keep the existing `app` and workflow. Rebuild the worker image if the module is bundled with it.

```python
from queuecumber.diagnostics import log


@app.activity(name="orders.label.v1", idempotent=True)
async def label(order: str) -> str:
    result = f"READY / {order.upper()}"
    log("Packing label prepared")
    return result
```

The executor adds `Started` and `Finished` messages around the handler. `log` writes structured entries with the current attempt context. Configure your log agent to collect worker stdout and parse JSON lines. Preserve plain supervisor messages separately. A plain `print` bypasses the attempt buffer. Keep credentials, connection strings and customer data out of messages.

## 2. Receive traces locally

Use an [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/configuration/) with the OTLP receiver and debug exporter. Save this test configuration as `collector.yaml`. Run the collector in the worker's network namespace, for example on the same host or in the same Kubernetes pod.

```yaml
receivers:
  otlp:
    protocols:
      http:
        endpoint: 127.0.0.1:4318
exporters:
  debug:
    verbosity: detailed
service:
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [debug]
```

Start `otelcol --config=collector.yaml` in one terminal. In the worker's environment, set the full [OTLP/HTTP traces endpoint](https://opentelemetry.io/docs/specs/otlp/) before starting the process.

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:4318/v1/traces
```

Queuecumber sends JSON over HTTP POST. The exporter uses the path exactly as configured. Plain HTTP is accepted only for `127.0.0.1`. For a separate Compose service or remote collector, configure HTTPS with a trusted certificate. Pass the variable to the worker container explicitly. A shell export on the host alone does not change a running container.

For production, replace the debug exporter in the traces pipeline with your backend exporter. Configure authentication on the collector's outbound connection. The debug exporter prints span details and provides no persistent trace storage.

## 3. Check one new run

Submit a fresh order. Reusing the key of a completed order can return its result without creating a new attempt.

1. Find `Packing label prepared` in the worker output and copy its `run_id`, `attempt_id` and `trace_id`.
2. In the collector output find an `activity` span for that trace. The worker also emits `activation` spans for visits to workflow code. Each attempt's trace ID is its UUID without hyphens.
3. With the [management API configured](../guides/cli.md), set `RUN_ID` and `ATTEMPT_ID` and supply an API key for each command.

```bash
queuecumber run graph "$RUN_ID" --cluster demo --namespace cloud \
  --tenant shop --token-stdin --json
queuecumber run logs "$RUN_ID" --attempt "$ATTEMPT_ID" --cluster demo \
  --namespace cloud --tenant shop --token-stdin --json
```

The panel keeps a bounded copy of up to 500 log entries or 256 KiB per attempt, whichever limit is reached first. Default log retention is three days after the attempt ends. If `incomplete` is true, check the external log store. `queuecumber_log_drops` counts incomplete buffers in the journal. It does not count individual lost lines.

The attempt log response includes `availability`. A buffer can be complete (`available`), incomplete (`partial`), past its TTL (`expired`) or cleared early (`evicted`). The API reports `disabled` when journal storage is off and `unavailable` when no buffer is available. See [log storage settings](../backend/maintenance.md).

With `QUEUECUMBER_LOG_STORAGE_ENABLED=false`, this worker skips the journal copy. Look for its messages in stdout. The API reports `unavailable` for a missing buffer while journal storage is enabled.

## 4. Link the management panel to external tools

Set these URL templates on the management API process. Replace the sample hosts and paths with links that open your backend's search or trace view. Keep the literal `{id}` and restart the API.

```bash
export QUEUECUMBER_TRACE_URL='https://traces.example.org/trace/{id}'
export QUEUECUMBER_LOGS_URL='https://logs.example.org/search?attempt_id={id}'
```

The API substitutes `trace_id` in the trace link and `attempt_id` in the log link. Both require HTTPS. Grant `runs.read` and the required `logs.read` or `traces.read` in both the cluster permission list and the user's tenant grant. Access to the external tools is managed separately.

Open the attempt in the [run timeline](../guides/inspect.md) or inspect `trace_url` and `logs_url` in the graph response. If the links are absent, verify permissions and templates. If the links open empty views, check ingestion, search fields and retention.

In the example below, the label activity logged `Packing label prepared` between `Started` and `Finished`. Select **Trace** to inspect the span or **Search logs** to find other messages for the same attempt.

![Successful label attempt with its trace ID, external links and three log entries](../../assets/panel/attempt.png)

Logs and spans are best effort. A collector outage, a full buffer or a process exit can leave gaps. Confirm the committed outcome in [execution history](../concepts/execution.md) before retrying an external operation.
