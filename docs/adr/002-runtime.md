# 002 · Executors and build changes

Accepted for PostgreSQL on December 20, 2026.

The default plan can run workflow and async I/O slots on the same event loop. Synchronous activities run in executor threads in separate processes. Isolated activities always have their own process. Each attempt keeps its own correlation ID, lease, heartbeat deadline and acknowledgement. Failure of an event loop can affect every slot in that process. Routing follows the registered pool.

Rust tracks attempts per slot and restarts executors per process. After three restarts in a minute, another failure disables its slots until worker replacement. If heartbeats fail during activation, check the lease and recover under the recorded policy. Test whether other pools continue serving separately from readiness for a build switch.

Activation locks the same deployments row that claims read with FOR SHARE. Session heartbeats publish warm capacity. PostgreSQL determines admission. Notifications accelerate detection. Old sessions enter DRAINING and their attempts continue past the warning threshold. To roll back, warm a compatible build and activate with the latest generation and a fresh key. Preserve schema extensions while attempts remain open.

## Automatic capacity · 22 December 2026

Keep pool sizing in the Rust supervisor. A single planner uses the journal catalog and host or container budgets for the read-only preview and startup. It preserves fixed settings and budgets lazy executors at their eventual capacity. Automatic expansion stops at 32 slots per worker. Fixed layouts allow 32 slots per named pool across all its processes and 64 slots per worker, counting lazy capacity and implicit pools. The plan is local to one supervisor. Avoiding shared storage for load samples keeps the algorithm independent of the journal backend.

Use a bounded set of processes and offers. The scheduler can withhold future claims, drain idle executors and wake them on renewed demand. A busy attempt always counts against the pool. Reusing the existing executor drain protocol preserves teardown and lease ownership. Keep at least one executor eligible in each healthy automatic pool. A worker restart picks up revised ceilings.

A fixed multiplier per CPU missed memory limits and nested request concurrency. The [order benchmark](../../examples/benchmark/orders/slot-results.json) favored four processes with two slots each at eight-slot capacity when memory permitted. Reconsider these heuristics if larger payloads, native thread pools or repeated memory pressure produce excessive delays. To roll back, drain and restart with a fixed pool configuration. No journal migration or protocol change is required for sizing.

## Process sharing and local IPC

The `shared` layout loads application imports once per process. The scheduler accounts for each named pool separately. A failure, blocking event loop or forced exit affects every pool in that process. Keep CPU-bound Python activities in separate processes to retain parallelism. A queued blocking call can lose the race to cancellation before it starts. A running thread retains its slot through cancellation until it returns or the grace period expires.

The worker and its child use a private, length-prefixed Protobuf stream. The Python SDK implements the subset of `contracts/executor.proto` used on this stream. It discards unknown fields with supported wire types and rejects groups and mismatched wire types. It is unsuitable as a transparent relay. The supervisor and application code run in the same trust domain. Do not expose this IPC channel to external clients.

Each frame is limited to 8 MiB before reading its body. The Python decoder additionally limits nesting to 16 levels and counts up to 65,536 field occurrences across the entire frame, including unknown fields. These local limits bound work and object allocation. They are stricter than the general wire format. Malformed input terminates the channel before dispatch. The reference Protobuf library remains a development dependency. Regenerate from the schema and run `tests/recovery/test_wire.py` on every codec change.

## Default layout · 22 December 2026

An unset `QUEUECUMBER_POOLS` selects `auto`. The previous implicit one-process-per-pool layout remains available as `{}`. A partial JSON object leaves omitted pools fixed. A manually declared shared group takes precedence. The planner packs automatic workflow and async slots together before checking the minimum memory budget. It charges the interpreter once, then charges each additional slot. Workflow capacity grows with the number of event loops. Blocking I/O gets up to two threads per process. Isolated activities retain process isolation.

A separate process per pool duplicates imports, while one event loop for all work couples unrelated failures and limits CPU parallelism. Start with up to one event loop per two cores, rounded up and capped at four. Prefer denser packing when the estimated memory is insufficient. We retain independent per-pool offer targets. Reclaim a process only when all its slots are idle and every pool has enough warm capacity elsewhere. Either pool can request a wake-up. Pending starts reserve capacity but cannot replace warm capacity for draining.

Review the policy when thread contention, CPU latency, downstream connection counts or correlated restarts increase. Pin a pool explicitly for isolation. A restart with `QUEUECUMBER_POOLS='{}'` restores the previous default without changing the catalog or journal.
