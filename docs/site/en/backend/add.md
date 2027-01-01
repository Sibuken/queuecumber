# Add a storage backend

Suppose you want Queuecumber to run on Redis with PostgreSQL completely absent. Kill the worker after it accepts an order. Another worker must discover the unfinished order, reject a late reply from the first worker and resume from the recorded history. This is the test of a journal replacement.

**PostgreSQL is the only supported persistent backend today.** The Redis design below describes implementation work. Setting `QUEUECUMBER_BACKEND=redis` on the current binary fails at startup. The [Redis activity example](../integrations/redis.md) only reads application data.

## 1. Identify what the new store owns

| State or operation | Interface | Implementation needed for Redis |
| --- | --- | --- |
| Start, signal, cancel, rerun, schedules and scoped reads | Python `Backend` in `python/queuecumber/backend.py` | An async client that uses the same keys, validation and atomic transitions as the worker |
| Schema and handler registrations | Rust `Backend::migrate` in `crates/queuecumber-core/src/backend.rs` | Versioned functions, index format and catalog with an installation lock and compatibility checks |
| Sessions, claims, leases, completions, timers and retries | Rust `Journal` in `crates/queuecumber-core/src/journal.rs` | An authoritative journal plus recoverable indexes for eligible work |
| Attempt logs and metrics | `LogSink` and `Journal::maintain` | Bounded snapshots, retention and metrics independent of lease renewal |
| API, UI and live updates | `ClusterCache`, `Management`, `ReadModel` | Offline snapshots, consistent pages, idempotency receipts and a change feed |
| Optional integrations | `Demand`, `Notifications`, `StartTarget`, `IntentSource` | Scale-to-zero, webhook delivery, outbox receiver and source, respectively |

Start with the worker and the Python producer. Add other capabilities explicitly. Unimplemented factories return an unsupported-operation error. Never send an unsupported operation to a PostgreSQL fallback. The workflow and activity functions stay unchanged.

## 2. Run a worker without PostgreSQL

Use a **disposable checkout** with Rust, Python 3.14 and uv. The test provider in `crates/queuecumber-core/tests/one_order.rs` supplies one order, runs the actual Python executor, records its outcome in memory and drains. It uses fixed IDs, loses state on exit and has no external clients. It tests the worker interface before you write a storage driver.

Save the following as `orders.py` at the repository root.

```python
from queuecumber import App

app = App("orders")


@app.workflow(name="orders.ship.v1")
async def ship(order: str) -> str:
    return order
```

Run the lease and completion tests, then create the provider crate. Cargo adds it to the root workspace.

```bash
cargo test --locked -p queuecumber-core --test one_order
cargo new --lib crates/queuecumber-one-order --vcs none
cp crates/queuecumber-core/tests/one_order.rs crates/queuecumber-one-order/src/lib.rs
```

Replace the empty dependencies section in `crates/queuecumber-one-order/Cargo.toml`.

```toml
[dependencies]
async-trait.workspace = true
queuecumber-core.workspace = true
serde_json.workspace = true
tokio = { workspace = true, features = ["macros", "rt"] }
```

In `crates/queuecumber/Cargo.toml`, add `one-order = ["dep:queuecumber-one-order"]` under `[features]` and `queuecumber-one-order = { path = "../queuecumber-one-order", optional = true }` under `[dependencies]`. Register the factory once inside `PROVIDERS` in `crates/queuecumber/src/backend.rs`.

```rust
#[cfg(feature = "one-order")]
&queuecumber_one_order::OneOrder,
```

Build only the binary with the new provider. The catalog file supplies handler definitions for this exercise. Use an empty directory for any real storage installation.

```bash
uv sync --locked
cargo build -p queuecumber --no-default-features --features one-order
unset QUEUECUMBER_DSN QUEUECUMBER_LISTEN_DSN QUEUECUMBER_OUTBOX_DSN QUEUECUMBER_CACHE_DSN WATCH_DSN
export QUEUECUMBER_APP=orders:app QUEUECUMBER_BACKEND=one-order
export QUEUECUMBER_HTTP=127.0.0.1:0
uv run --locked target/debug/queuecumber catalog export > catalog.json
uv run --locked target/debug/queuecumber worker start
```

Expect one `one-order {"success":"BOX-17"}` line, a `COMMITTED` acknowledgement at revision 2 and `DRAINED`. If the name is unknown, check the feature and registration. If the executor cannot register, export the catalog again using the exact same application and build. Use `cargo tree -p queuecumber --no-default-features --features one-order` to check which drivers are linked.

## 3. Replace the in-memory state with Redis

For a real adapter create `crates/queuecumber-redis`, register a separate `redis` feature and implement `Backend::worker` with a Redis connection pool. Read Redis settings in that provider. Keep all driver-specific operations in its crate. The existing PostgreSQL implementation in `crates/queuecumber-postgres/src/worker.rs` illustrates the contract.

Start with a single Redis primary. Use a versioned prefix and isolate each deployment, namespace and tenant. One possible layout follows.

| Data | Suggested representation | Recovery rule |
| --- | --- | --- |
| Starts | Keyed record for namespace, tenant, workflow and request key | Compare the stored request excluding only the generated run ID. Return the original ID on retry. Reject changed inputs. |
| History | Ordered events per run with a monotonic revision | Never trim events needed by open workflows. Keep a recoverable index of open runs. |
| Work | Command records and sorted sets for eligible times, retries, timers and lease deadlines | Rebuild secondary indexes from the authoritative records after interruption. |
| Delivery | Stream entries carrying command IDs | Recheck the command before claiming it. Duplicate and missing notifications must be harmless. |
| Ownership | Session, attempt ID, generation, epoch, lease expiry and terminal receipt | Compare the complete owner token and expected revision inside the transition. |

Use short [Redis Functions](https://redis.io/docs/latest/develop/programmability/functions-intro/) to prevent concurrent operations from interleaving. Validate all keys, types and preconditions before the first write. Bound each scan and avoid external I/O inside a function. Do not assume a script error rolls back earlier writes.

1. **Start.** Persist the request, first event and ready command together. A lost response must be safe to repeat using the same key.
2. **Register.** `init` returns a fresh session and a handler catalog. `scan(worker, register, free)` registers or refreshes the session. Return admission, mode, generation, candidate pools and the next retry delay in milliseconds. Returning all free pools is safe. Keep the final admission check in `claim`. Stop new claims on drain and wait for active attempts before confirming `drained`.
3. **Claim.** Implement `claim(session, pool, capacity)`. The supervisor requests between one and four free slots in one pool. Return up to that many `Claim` values in dispatch order, or an empty vector if idle. A backend can return fewer items. For each item enforce routing and limits, advance the epoch, grant a separate lease using storage time and include the full ordered history for workflows or the stable effect ID and attempt number for activities. Count each start towards the fairness policy. A lost reply must never trigger a blind repeat of the batch.
4. **Renew.** Return the actual expiry interval and renewal cadence from `lease_policy`. A stale token cannot extend another attempt. The worker stops locally when it cannot confirm ownership. Storage decides which result can commit.
5. **Finish.** Persist the decision, history, receipt and any next work atomically. Use `Committed`, `Duplicate`, `Conflict`, `Stale` and `RevisionConflict` as shown in the fixture. Acknowledge transport delivery only after the outcome is recorded. Reconcile uncertain external writes or send them for review.
6. **Recover.** Signal readiness through `listen(session, wake)` after subscription and each reconnect. Treat targeted notifications as hints. Run bounded timer, schedule and lease recovery in `maintain` even if no slots are free. If you elect a coordinator, test takeover during pending work. [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/) can reassign idle stream deliveries. It cannot grant an execution lease. Trim only entries that can safely be recovered or discarded.

## 4. Connect the producer and management API

Implement all five [Python client methods](contract.md) in a driver-specific module. Add an optional Redis extra. Use `Client(app, "orders", "shop", backend=adapter)` with a configured instance. The worker's environment variable selects its compiled provider independently. Both sides must agree on data format, scope and function version.

Reject a supplied SQLAlchemy session when the driver cannot join the caller's transaction. In a Redis-only installation leave the PostgreSQL [business outbox](outbox.md) disabled. If an application already uses PostgreSQL, a PostgreSQL source can deliver to a Redis `StartTarget` after that target is implemented. Select the source separately with `QUEUECUMBER_OUTBOX_BACKEND`.

For the management API, use Redis connections for the configured clusters and snapshot cache. Manual starts require a trusted `Management::manual_module` that commits the application change, start and receipt together. Leave these starts disabled if the hook depends on psycopg. Publish the exact capabilities and limits of each deployment.

### Support managed sources

Implement `Journal::subscriptions` only if the journal can fence a delivery and persist its result atomically. Keep transport handles inside the driver. Implement `SubscriptionStore::capabilities` and advertise starts only when the schema and grants support them. Accept an `OwnershipToken` and an `EventAction` in `dispatch`. Use the trusted binding for namespace, tenant and source. Ensure that concurrent identical starts converge on a single run, including after owner turnover and run completion. An uncertain commit is a retryable error. A permanent rejection follows the declared delivery policy.

For subscription management, implement the optional Python `subscription_command` interface. Keep `validate` read-only and use the same binding rules as assignment. Set `subscription_starts=True` in the test profile and implement `acquire_reader`, `release_reader` and `deliver` to run `test_ac801_event_delivery`.

## 5. Verify the replacement

Run `make test-backends` for the PostgreSQL baseline. Implement the fault controls in `tests/backends/profile.py` and register a `Lab` in `tests/backends/profiles.py`. Use a standalone Compose file with a Redis service, a test container built with the Redis feature and no PostgreSQL environment variables. Declare `shared_sql_session=False`. Once registered, run `QC_BACKEND_LAB=redis make test-backends`. Inspect `capabilities.json` and `results.xml` in the printed directory.

| Experiment | Evidence to collect |
| --- | --- |
| Stop the owner while two workers run | A new attempt after expiry, one committed outcome, rejection of the old token and no repeated unknown effect |
| Drop notifications, replay messages and restart consumers | Every due command resumes once. No open command depends on a trimmed stream entry. |
| Lose the reply after a successful finish | An identical retry is a duplicate. A changed retry conflicts. No second continuation appears. |
| Restart Redis, then test primary failover separately | Compare submitted IDs and acknowledged revisions with recovered history. Report any lost writes and review ambiguous operations before resuming. |

Document the actual [persistence policy](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) and [replication guarantees](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/). Asynchronous replication can lose acknowledged writes during failover. Worker recovery tests cannot establish storage durability. Changing the selector never transfers open runs between databases.
