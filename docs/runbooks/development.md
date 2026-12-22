# Development and verification

[Project overview](../../README.md) · [Examples](../../examples/README.md) · [Publishing the SDK](pypi.md) · [Building the docs](../README.md)

## Local setup for development

Use Python 3.14 or 3.15, uv, the Rust toolchain pinned in rust-toolchain.toml and Docker Compose. Run commands from the repository root.

```sh
uv sync --locked --extra postgres
make lint
make check-locks
make check-package
uv run --locked --extra postgres pytest --collect-only -q
```

Run `make format` for Ruff formatting, import sorting and rustfmt. Run `make locks` after changing dependencies. Direct Python dependencies use compatible releases. For example, `psycopg[binary]~=3.3.10` accepts releases from 3.3.10 up to 3.4, excluding 3.4. The root and example projects have separate `uv.lock` files. Docker installs exact versions with hashes from `requirements.lock` for tests and `requirements-runtime.lock` for the PostgreSQL runtime. Run `make test-examples` for the isolated example environment. The verify targets below exercise PostgreSQL.

| Directory | Contents |
| --- | --- |
| [python/queuecumber](../../python/queuecumber) | Python SDK, executors, application catalog and manual callbacks |
| [backend.py](../../python/queuecumber/backend.py) and [postgres.py](../../python/queuecumber/postgres.py) | Client protocol and optional SQLAlchemy adapter |
| [outbox.py](../../python/queuecumber/outbox.py) | Transactional producer and ORM mapping for the application database |
| [crates/queuecumber](../../crates/queuecumber) | Rust binary, scheduling, IPC, management HTTP API and CLI |
| [queuecumber-core](../../crates/queuecumber-core) | Worker, snapshot cache and management interfaces |
| [queuecumber-postgres](../../crates/queuecumber-postgres) | PostgreSQL queries, transactions, listeners and connection pools |
| [migrations](../../crates/queuecumber-postgres/migrations) and [contracts](../../contracts) | PostgreSQL, OpenAPI and Protobuf |
| [examples](../../examples/README.md) | SDK examples, applications and lab fixtures |
| [tests](../../tests) and [bench](../../bench) | Acceptance tests, shared fixtures and measurements |
| [ui](../../ui) and [deployment examples](../../examples/deployment/README.md) | Dashboard and deployment kits |

The UI uses TypeScript 7. The [OpenAPI generator](../../ui/tools/openapi/package.json) runs in its own npm workspace with TypeScript 5 to match its peer dependency. Run `npm --prefix ui ci`, then `npm --prefix ui run types` to regenerate the client types.

Docker builds the release binary and runtime dependencies by default. Compose uses the test target for verification. Install your application in the image and set `QUEUECUMBER_APP=myapp.workflows:app` consistently for migration, API and workers. Supply this value through trusted startup configuration.

## Recovery

With Docker Compose v2 or later, Python 3.14 and Make, run the recovery suite.

```sh
make verify-001
```

The first build downloads images and Cargo and Python dependencies. Each run creates a unique Compose project with PostgreSQL 15, PgBouncer in transaction mode, a cloud simulator and two Rust replicas with warm Python processes. Each listener connects directly to PostgreSQL. Only the host controls Docker. The test removes worker A, then cleans up the databases and disposable disks.

In `reports/qc*/`, inspect commands.log, per-case JSON histories, attempts, owners, independent counters and the two worker logs.

| Case | What it exercises |
| --- | --- |
| timer | Application rollback, committed start and loss of A before the timer fires |
| suppress | Suppressed notifications while A remains subscribed |
| commit | Lost acknowledgment of the s1 commit followed by a repeated write |
| before | Failure before dispatch to Python |
| safe | Loss of A after creation and retry with the same key |
| review | Loss of A without a key, NEEDS_REVIEW and a repeated operator decision |

For local IPC development install requirements.lock with Python 3.14 and use Rust 1.100.0. Regenerate bindings from the repository root.

```sh
protoc -I contracts --pyi_out=python/queuecumber --descriptor_set_out=/tmp/executor.pb executor.proto
python tools/generate.py /tmp/executor.pb
```

The [snapshot example](../../examples/snapshot/__init__.py) uses a fixed cloud catalog, trusted application code, a test database role and one workflow and async_io slot per replica. These credentials and permissions are for local testing only.

## Processes and rolling upgrades

`make verify-002` connects two worker projects to PostgreSQL 15 and PgBouncer on a shared network. It stops the pooler, kills children, blocks an event loop and tests generation changes and two shutdown paths. Use Linux containers. Measurements, logs and session snapshots are under `reports/qc*/`.

Set `QUEUECUMBER_APP=runtime` for the [sample](../../examples/lab/runtime.py) on both replicas and the migrator. Run `queuecumber db migrate` before `queuecumber worker start`. Assign a distinct `QUEUECUMBER_BUILD` to each build. Warm the replacement with the same catalog and wait for HTTP 200 on /readyz. Switching requires the [management API](#management) and namespace-wide access. Set `QUEUECUMBER_API_KEY` for the CLI as described below.

```sh
queuecumber deployment activate cloud --build-id b --expected-generation 3 \
  --cluster demo --namespace cloud --reason rollout --idempotency-key rollout-b
queuecumber worker drain "$SESSION_ID" --expected-generation 4 \
  --cluster demo --namespace cloud --reason rollout --idempotency-key "drain-$SESSION_ID"
```

Activating generation 3 returns generation 4. Retrying the same key and arguments returns the original response. Former sessions enter DRAINING automatically. Use `worker drain` for a single session. Before planned removal wait for DRAINED in logs or queuecumber.worker_sessions.mode. A warning does not interrupt an activity.

| Setting | Meaning |
| --- | --- |
| `QUEUECUMBER_POOLS` | JSON counts of warm processes by pool. Default one per active pool. The [test configuration](../../tests/runtime/worker.yaml) uses five processes with one slot each. |
| `QUEUECUMBER_HTTP` | Probe address, default 127.0.0.1:8080. Keep /startupz, /livez, /readyz and /metrics private. They are unauthenticated. |
| `QUEUECUMBER_DRAIN_WARN_MS` | Drain warning threshold, default 300000 ms |
| `QUEUECUMBER_TERMINATION_MS` | SIGTERM budget, default 50000 ms. Allow enough time before the container is killed. |

Async activities default to async_io and synchronous activities to isolated. Use `pool="blocking_io"` for blocking synchronous I/O or `pool="isolated"` for a dedicated async process. One `@app.lifespan` hook exposes a single object in `ctx.resources`. Multiple hooks expose a tuple in registration order and close in reverse. See [process isolation](../adr/002-runtime.md).

## Workflow semantics

`make verify-003` runs the [replay corpus](../../tests/replay), [PostgreSQL and process checks](../../tests/workflow/test_flow.py) and disk loss during retry. The report directory contains commands.log, results.xml, worker logs and switch.json with independent HTTP counters. For [batch workflows](../../examples/vm_batch/__init__.py), use a separate database and set `QUEUECUMBER_APP=batch` before migration and startup.

Submit a batch through a configured Client and retrieve its report.

```python
from examples.vm_batch import batch

handle = await client.start(batch, ["ok", "bad"], idempotency_key="order-1")
report = await handle.result(timeout=30)
summary = await client.summary(handle.run_id)
```

- `ctx.gather` preserves input order. Each position has its own history and run_id. The window applies within the group. Children already started can finish after parent cancellation. Use `ctx.spawn` and `handle.run_id` for child IDs.
- `ctx.defer` defaults to STOP. Inspect runs.closing, steps, compensations and history after a failure. Resolve the cause before calling `client.resume`.
- queue_timeout, workflow_timeout, attempt_timeout, heartbeat_timeout and request_ttl use seconds. Workflow time starts at the first claim.
- Use `@app.workflow(deduplication_key=...)` to merge active runs. Pass `authorize(namespace, tenant, action, target)` to Client. Omitting it assumes trusted callers.
- Retry a closed failed item with `client.rerun(run_id, idempotency_key=..., reason=...)`. Failed-only reruns require the parent input to match the ordered list of child inputs.

[History format and replay limits](../adr/003-workflow.md)

## Scheduler and distributed limits

`make verify-004` exercises dispatch with PostgreSQL 15, three Rust processes, Python pools, revision changes, PgBouncer outages and schedule races. See [scheduling examples](../../examples/scheduler/__init__.py) and [decisions](../adr/004-scheduling.md). Use a dedicated test database with `QUEUECUMBER_APP=scheduler`.

### Dispatch

- Set `queue="gpu"` on the handler and `QUEUECUMBER_QUEUE=gpu` on its Rust process. The default queue is default. Warm every required queue and pool before switching.
- Priorities high, normal and low carry weights 8, 3 and 1. Use `fairness_key=lambda req: req.project` to rotate projects within a class.
- Set `concurrency_key=lambda req: req.project`, `concurrency_limit=10` and optionally a shared limit_name. A gather window applies to its group only.
- Use `lock_key=lambda req: req.disk` for mutual exclusion. Conflicts are rejected by default. Set `lock_mode="WAIT"` to queue a later request.

### Shared external call budget

```python
app.rate_policy("nova", rate=10, burst=3)


@app.activity(
    name="cloud.read.v1", rate_policy="nova", rate_key=lambda req: req.project
)
async def read(ctx: ActivityContext, req: Request) -> str:
    async with ctx.rate_limit("nova", key=req.project):
        return await ctx.resources.read(req.disk)
```

Rate is measured in admissions per second. Initial capacity defaults to one. The first matching policy and key reuse the start admission. Later calls spend new ones. In synchronous handlers use `with ctx.rate_limit_sync("nova", key=req.project)`. Database loss suspends admission within the attempt deadline.

### Schedules

Give each schedule one owner. Here normal is a handler from the scheduling example and the client belongs to project t.

```python
app.schedule(
    "daily", normal, "report", tenant="t", cron="0 9 * * 1-5", zone="Europe/Moscow"
)
await client.schedule("refresh", normal, "refresh", interval=300)
await client.pause_schedule("daily")
await client.pause_schedule("daily", False)
```

Migration publishes code definitions for QUEUECUMBER_BUILD. Activation admits updates from that build. Operators can edit their definitions and pause schedules from either source. Use timezone-aware at for one-time execution. Intervals are in seconds. Overlap retains the latest pending instant by default. For several missed instants use `misfire="CATCH_UP", catch_up=3, overlap="PARALLEL"`.

## Management

`make verify-005` exercises two clusters, two API replicas and simulated cloud and webhook endpoints. See [OpenAPI](../../contracts/openapi.yaml), [control decisions](../adr/005-control.md) and reports/qc*/results.xml.

### Local setup

Generate a random API key in a secret manager, for example with Python `secrets.token_urlsafe(32)`. Use an image with dependencies installed. Set `QUEUECUMBER_LISTEN_DSN` to a direct connection to the target journal and run migrations first.

The manual snapshot start below records the volume and actor in an example-owned table. For this example only, run `python -m examples.snapshot.setup_manual` after migration in the snapshot journal. The gateway needs usage on `snapshot_example` and insert access to `snapshot_example.manual_operations`. This table belongs in the same database as the run so both changes commit together. Ordinary SDK starts and monitoring work without it.

```sh
export QUEUECUMBER_API_KEYS="$(python -c '
import getpass, json
print(json.dumps([{
    "name": "local", "role": "operator", "key": getpass.getpass("Operator API key: "),
    "workflows": ["cloud.prepare_snapshot.v1"],
    "scopes": [{"cluster": "demo", "namespace": "cloud", "tenant": tenant}
               for tenant in ("project-1", "")]
}]))')"
export QUEUECUMBER_CLUSTERS='{"demo":{"dsn_env":"QUEUECUMBER_LISTEN_DSN","permissions":["clusters.read","runs.read","catalog.read","runs.start","deployments.activate","workers.drain"]}}'
queuecumber ui
```

The API listens on 127.0.0.1:8170 by default. For a different port set QUEUECUMBER_UI_PORT, exact QUEUECUMBER_ORIGIN and QUEUECUMBER_API for the client. Set QUEUECUMBER_EMBED_UI=1 when starting a worker for embedded mode. Probes use a separate port.

The empty tenant enables namespace operations separately from project access. To grant metadata access only, select the `read` role. Review the [configuration and rotation guide](../site/en/deployment/access.md). In a separate client shell, inject only the individual key as `QUEUECUMBER_API_KEY`.

```sh
queuecumber workflow list --cluster demo --namespace cloud --tenant project-1 --json
printf '%s\n' '{"volume_id":"vol-17"}' | queuecumber run start cloud.prepare_snapshot.v1 \
  --workflow-version 1 --cluster demo --namespace cloud --tenant project-1 --input-file - \
  --idempotency-key restore-172 --reason 'Recovery check' --json
```

The CLI sends a bearer token. For multiple commands pipe the API key on the first line to `queuecumber auth login --token-stdin`, then one JSON argument array per line, such as `["auth","status"]` and `["auth","logout"]`. Use a file path for JSON input in that session. Retry lost responses with the same idempotency key and body.

### Network access and notifications

Keep the upstream on private loopback. Terminate TLS at a trusted reverse proxy. Set `QUEUECUMBER_ORIGIN` to the external HTTPS origin. Strip identity and forwarding headers. Preserve client Authorization headers. Share `QUEUECUMBER_SESSION_SECRET` across replicas. Restart every API replica after updating keys.

Notifications default to off. Configure `QUEUECUMBER_WEBHOOKS={"demo":{"ops":"https://hooks.example.org/queuecumber"}}` and insert `('cloud','project-1','ops')` into queuecumber.destinations on the target cluster. Use HTTPS or HTTP on 127.0.0.1 for testing. The payload includes cluster and event IDs, event type and count. Deduplicate by event_id. After three failures inspect exhausted deliveries with `notification list`.

## Dashboard and diagnostics

Use Node.js 26.13.1 and npm 11.20.0. Full verification requires Docker and Playwright browsers.

```sh
cd ui
npm ci
npm audit --audit-level=critical
npm run types
npm run check
npm test
npm run build
npx playwright install chromium --only-shell
npx playwright install firefox
cd ..
make verify-006
```

The suite rebuilds the panel. Find both themes, network logs and pytest results under reports/qc*/. Obtain the manifest SHA-256 from a trusted source before installation.

```sh
python3 tools/publish_ui.py ui/dist /srv/queuecumber/panel "$TRUSTED_MANIFEST_SHA256"
export QUEUECUMBER_UI_DIR=/srv/queuecumber/panel
queuecumber ui
```

Run migrations and configure [access](#management) first. Open http://127.0.0.1:8170 and enter your API key.

The installer verifies API compatibility, paths and hashes, then atomically updates current on the same filesystem. For critical releases add `--critical`. The installer atomically replaces `session-epoch` in the shared panel directory before it changes the release pointer. Previously issued browser cookies then fail on every replica using this directory. API keys remain valid. See [rollback](../adr/006-observability.md).

### Executor diagnostics

Use `from queuecumber.diagnostics import log` and `log("Preparation started")`. Never log secrets. Field masking cannot sanitize arbitrary text. Plain print bypasses the panel buffer.

Configure OTEL_EXPORTER_OTLP_TRACES_ENDPOINT for OTLP/HTTP JSON over HTTPS. Local tests can use HTTP on 127.0.0.1. Configure `QUEUECUMBER_TRACE_URL=https://trace.example.org/{id}` and `QUEUECUMBER_LOGS_URL=https://logs.example.org/{id}` on the API. Grant traces.read and logs.read in the cluster configuration for operators.

### Retention

The coordinator samples metrics every two seconds. A separate connection calls `queuecumber.cleanup_category(now(),200,category)` for each category roughly once a minute. Only failed categories and those that reach 200 items run again at the next two-second tick. Configure queuecumber.retention. Defaults are 30 days for FAILED and TIMED_OUT histories, seven for other closed runs, three for logs, 365 for audit and 90 for receipts. Request keys use expires_at. Purging history and graph data preserves steps, attempts, inputs and results for recovery and reruns. Full project deletion requires a separate procedure.

## PostgreSQL deployment

[Installation and rollback](release.md) · [Backup and recovery](restore.md) · [Verification design](../adr/007-release.md)

Use a dedicated machine with Docker Compose, the pinned Rust toolchain, Python 3.14 in .venv, the dependencies in requirements.lock, kubectl, kind v0.30.0 and the dashboard tools above. Preload `docker pull kindest/node:v1.34.0`. The suite uses disposable PostgreSQL 15 instances, private networks and a separate kubeconfig. Budget more than six hours for `make verify-007`. It includes a six-hour soak, 1/2/4/8-replica tests, regressions 001–006, two 15-minute operations, faults, dashboard latency and twenty worker failures.

| Command | Coverage |
| --- | --- |
| `make test-compose`, `make test-k8s` | Switch builds during a long operation |
| `make bench-cold` | Five cold starts each for timers, retries, schedules and lease expiry |
| `make test-adapters` | Compose wakeup and cross-database delivery |
| `make test-restore` | [Logical restore and reconciliation](restore.md) |
| `make test-pitr` | [WAL point-in-time recovery](restore.md) |
| `make test-faults` | Partition, database outage, recovery and collector failure |
| `make test-supply` | Component inventory and critical finding fixture |
| `make bench-smoke` | Short generator check |
| `make bench`, `make soak` | Scaling, bursts and sustained load |
| `make bench-postgres` | [Compare PostgreSQL scheduler plans](postgres-scheduler.md) on a fixed queue |
| `make test-observers`, `make test-recovery-latency` | Dashboard visibility after build and recovery time |

Both `make bench-cold` and `make test-adapters` build the host binary with Cargo before starting the lab. Cold starts use `queuecumber watch PROJECT --file FILE --once`. PostgreSQL timestamps the detection so it shares a clock with the journal.

Individual runs print a directory under reports/qc*. The release suite uses reports/verify-007-&lt;id&gt;/. Keep logs and CSV files private because they contain test inputs. See reports/inventory.json for components. GitHub Actions runs RustSec, pip-audit, npm audit and Trivy. Require successful supply and regression checks before publication.

### Storage and delivery contract

`make test-backends` runs AC-801 in a separate Compose project. PostgreSQL 15 is supported. Inspect capabilities.json for transport, limitations and SQLAlchemy transaction support. The suite writes scenario outcomes to results.xml. See [Add a storage backend](../site/en/backend/add.md) for a worker without PostgreSQL and the steps to register another profile.

The suite misses a LISTEN/NOTIFY wakeup, recovers pending work after restart and repeats the notification twice. History must contain one accepted outcome. Other scenarios cover lease loss, uncertain effects, concurrency limits and visibility after commit or rollback.

### Test summary

`make verify-007` prints the report directory before starting. steps.json records UTC timestamps, exit codes and lab subdirectories. A running step has a null exit code. The suite stops on first error and writes steps and measurements to summary.md. After a hard interruption inspect the last recorded step.

| Status | Meaning |
|---|---|
| `running` | No final status yet |
| `passed` | All checks passed with complete data. Review deviations before acceptance. |
| `incomplete` | Commands succeeded but measurements are missing or versions differ |
| `failed` | A command failed or data is inconsistent |

Failed and incomplete runs return nonzero. Only the current run's five measurement directories contribute to the summary. Rebuild the report offline using the printed directory.

```sh
ROOT='reports/verify-007-<id>'
.venv/bin/python -m bench.report --strict "$ROOT/soak" "$ROOT/bench" "$ROOT/test-observers" "$ROOT/test-recovery-latency" "$ROOT/bench-cold" > "$ROOT/measurements.md"
```

A single directory suffices for a preliminary report. For a full report use soak, bench, test-observers, test-recovery-latency and bench-cold from one run.

```sh
.venv/bin/python -m bench.report "$SOAK_DIR" > reports/partial.md
.venv/bin/python -m bench.report --strict "$SOAK_DIR" "$BENCH_DIR" "$OBSERVERS_DIR" "$RECOVERY_DIR" "$COLD_DIR" > reports/summary.md
```

Set the variables to the directories printed by each command. Strict mode exits 1 on missing measurements or mixed versions. Contradictions return 2 even without strict mode. Latency target misses appear separately.

Each profile recomputes p50, p95 and p99 from samples.jsonl and timers.jsonl, compares IDs with runs.csv and checks one start and successful outcome per run in history.csv. CSV snapshots become available at shutdown. Preserve each lab directory and cross-check raw data, journal and test results.

### Separate business database

Keep orders and the extra qc_starts table in the business database. Use a separate Queuecumber database for queues, history, timers, attempts and other internal tables. Both can run on one PostgreSQL server. See the [order example](../../examples/fastapi_sqlalchemy/README.md).

| Process | Environment | Purpose |
|---|---|---|
| `queuecumber db migrate` | `QUEUECUMBER_LISTEN_DSN`, `QUEUECUMBER_APP` | Install the journal schema and publish the catalog |
| `queuecumber outbox migrate` | `QUEUECUMBER_OUTBOX_DSN` | Install [qc_starts and its index](../../crates/queuecumber-postgres/sql/outbox.sql) in the business database |
| `queuecumber outbox relay --watch` | `QUEUECUMBER_OUTBOX_DSN`, `QUEUECUMBER_DSN` | Forward business requests to the journal |
| `queuecumber outbox status` | `QUEUECUMBER_OUTBOX_DSN` | Report pending, review and lag_seconds as JSON |

`queuecumber db migrate` applies [the embedded migrations](../../crates/queuecumber-postgres/migrations) with Refinery and publishes the application catalog in one transaction. Revision history lives in `queuecumber.schema_migrations`. Use a fresh journal for the native baseline. To run without Python, provide `QUEUECUMBER_CATALOG_FILE` or pass `--schema-only` to skip publication.

`queuecumber outbox migrate` installs the application table and partial index without creating a revision table. For operator SQL, use `queuecumber db sql roles`, `queuecumber db sql queue-waits` or `queuecumber db sql queue-locks` to print the corresponding [script](../../crates/queuecumber-postgres/sql) for review.

The outbox installer rejects a database containing the queuecumber schema. Use the same search_path resolution for all outbox roles. Workers do not require outbox access. Limit credentials to processes that need them. Without --watch, the relay processes one batch. Supervise long-running relays and restart after connection failure.

Create `outbox = Outbox(app, namespace, tenant_id)` with `from queuecumber.outbox import Outbox`. Call `await outbox.enqueue(session, workflow, request, key=order_id)` in the same AsyncSession transaction as your business write. Use one stable key per intent. The producer checks scope, authorization, registration and input type. Your application commits or rolls back.

Run `queuecumber outbox relay --watch` as a separate process. Select the source with `QUEUECUMBER_OUTBOX_BACKEND` and the target with `QUEUECUMBER_BACKEND`. Both default to PostgreSQL. Poll `queuecumber outbox status` for pending, review and lag_seconds. The source records the run ID in accepted only after the target commits. These databases commit independently, so delivery can repeat.

Delivery lasts 24 hours and keys last 48 hours. Retry delays increase to 300 seconds. For review, match namespace, tenant, workflow and request_key against request_keys and target history. Verify the prior run ID before manual resolution. Never generate a replacement key automatically. Webhook notifications use a separate outbox.
