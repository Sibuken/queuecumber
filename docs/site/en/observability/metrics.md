# Connect Prometheus and Grafana

An order has been waiting for a minute. Check whether workers can take new attempts, how long the oldest command has waited and whether timers are firing on time. Use [logs and traces](traces.md) to follow one order.

## 1. Check the worker endpoint

With a [worker on the host](../deployment/host.md), run these commands from the same host.

```bash
curl -fsS http://127.0.0.1:8080/metrics
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/readyz
```

Expect `queuecumber_available_slots`, `queuecumber_busy_slots` and HTTP 200 from a ready worker. The supervisor serves metrics even when the worker cannot accept work. The elected coordinator samples PostgreSQL every two seconds over a separate direct connection. Other replicas read the latest snapshot once a second and ignore samples older than ten seconds. Journal metrics can disappear while connections recover.

For the [label tutorial](../tutorial/first-workflow.md), run the check inside the container before cleanup.

```bash
docker compose -f examples/labels.compose.yaml exec -T worker \
  python -c "from urllib.request import urlopen; print(urlopen('http://127.0.0.1:8080/metrics', timeout=3).read().decode())"
```

`QUEUECUMBER_HTTP` defaults to `127.0.0.1:8080`. If Prometheus runs in another container, bind the worker to `0.0.0.0:8080` on a private network and use a reachable worker address. The same port serves unauthenticated probes. Restrict access to monitoring and probe clients. Scrape each replica directly so you can identify a failing process.

## 2. Configure Prometheus

Save this as `prometheus.yml` for a local Prometheus 3 instance. If you already have a configuration, merge the job into `scrape_configs`. Give workers sharing a journal the same `journal` label. The [scrape configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/) includes a fallback for plain text responses.

```yaml
scrape_configs:
  - job_name: queuecumber
    scrape_interval: 15s
    metrics_path: /metrics
    fallback_scrape_protocol: PrometheusText0.0.4
    static_configs:
      - targets: ["127.0.0.1:8080"]
        labels:
          journal: shop
```

Run `promtool check config prometheus.yml`, then start `prometheus --config.file=prometheus.yml` or reload your existing instance. In Prometheus, query `up{job="queuecumber"}`. Expect one series with value 1 for each worker. A zero means the scrape failed. If the series is missing, check service discovery and the job name.

## 3. Build the dashboard

Add a [Prometheus data source](https://grafana.com/docs/grafana/latest/datasources/prometheus/configure/) in Grafana. Enter the Prometheus URL reachable from Grafana, such as `http://127.0.0.1:9090` when both processes share a host. Choose **Save & test**. Use these PromQL queries in separate panels.

| Question | Query |
| --- | --- |
| How many coordinators are active? | `sum by (journal) (queuecumber_coordinator{job="queuecumber"})` |
| How many slots can take work? | `sum by (journal) (queuecumber_available_slots{job="queuecumber"})` |
| How many slots has automatic sizing paused? | `sum by (journal) (queuecumber_paused_slots{job="queuecumber"})` |
| Which executor groups restarted? | `increase(queuecumber_restarts_total{job="queuecumber"}[5m])` |
| How many commands are due? | `max by (journal) (queuecumber_queue_depth{job="queuecumber"})` |
| How long has the oldest due command waited? | `max by (journal) (queuecumber_queue_age_seconds{job="queuecumber"})` |
| How late is the oldest armed timer? | `max by (journal) (queuecumber_timer_lag_seconds{job="queuecumber"})` |

Slots belong to individual workers. Every worker connected to the same journal reports the same database population. If two replicas each report 12 due commands, the journal contains 12. Summing those snapshots would show 24. A stale snapshot can also distort a maximum. Check readiness and the underlying journal before changing capacity.

## 4. Test alerts with a disposable order

In staging, submit a fresh order and find its run ID. A short job can finish between scrapes. Look for its [recorded history](../guides/inspect.md) even if the depth graph stays flat.

- For an always-on worker, alert when `up{job="queuecumber"} == 0` persists across several scrapes. Monitor disappearance of expected targets separately. Allow for intentional [scale-to-zero](../deployment/kubernetes.md).
- For a service that expects dispatch within 30 seconds, try `max by (journal) (queuecumber_queue_age_seconds{job="queuecumber"}) > 30` for two minutes. Adjust both thresholds to your service. Check [queue reasons](../guides/queues.md) before adding replicas.
- An increase in `queuecumber_loop_blocks` points to a [missed event loop heartbeat](../guides/monitoring.md). Find the affected instance and compare its logs with the attempt.

Keep order, run and attempt IDs in logs and spans. Using them as metric labels creates a new time series for every request.

## 5. Separate connection waits from PostgreSQL work

Each Rust worker exposes its own PostgreSQL pool metrics at `/metrics`. Scrapes read local counters without querying PostgreSQL. The `pool` label identifies `scheduler`, `renewals`, `tasks` or `logs`. The first two each reserve one slot from `QUEUECUMBER_DB_POOL_SIZE` (default 8). Tasks get the remaining six. Logs have their own single connection. The listener, coordinator, APIs, outbox and application connection pools are outside these numbers.

| Question | PromQL |
| --- | --- |
| How many connections are checked out? | `queuecumber_postgres_pool_active` |
| How many sessions are cached? | `queuecumber_postgres_pool_idle` |
| How many slots can a pool use? | `queuecumber_postgres_pool_capacity` |
| How many new connections succeeded? | `increase(queuecumber_postgres_pool_created_total[5m])` |
| How often did the worker reuse a session? | `increase(queuecumber_postgres_pool_reused_total[5m])` |
| How many sessions did the worker discard? | `increase(queuecumber_postgres_pool_discarded_total[5m])` |

What is the p99 slot wait in milliseconds?

```promql
1000 * histogram_quantile(0.99,
  sum by (journal, pool, le) (
    rate(queuecumber_postgres_pool_wait_seconds_bucket[5m])
  )
)
```

Which journal operations are slow at p95?

```promql
1000 * histogram_quantile(0.95,
  sum by (journal, operation, le) (
    rate(queuecumber_postgres_sql_seconds_bucket[5m])
  )
)
```

Use `0.50`, `0.95` or `0.99` for the median, p95 or p99. Keep `instance` in the grouping to investigate a single worker. Histograms are cumulative for the process lifetime. Apply `rate` before summing buckets across workers.

Pool wait ends when a slot is granted. Opening a connection takes place afterwards. An operation timer starts after checkout and measures the Rust client's round trip, including PostgreSQL execution, lock waits and network time. Each retry counts separately. Retry backoff is excluded. The `log_batch` operation covers a whole transaction. Operation labels are fixed names such as `scan`, `claim_batch`, `finish` and `renew`. A cancelled or failed query may discard its session.

When SQL latency grows while pool wait stays small, inspect [PostgreSQL and the queue](../guides/queues.md) before increasing the pool size. See the [order benchmark](../guides/order-load.md) for a comparison of worker layouts.
