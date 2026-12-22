# 002 · Executors and build changes

Accepted for PostgreSQL on December 20, 2026.

By default each warm Python process serves one slot. Synchronous handlers use a dedicated executor thread. Only async I/O processes may share their event loop across concurrent slots. Each attempt keeps its own correlation ID, lease, heartbeat deadline and acknowledgement. Failure of an event loop can affect every slot in that process. Routing follows the registered pool.

Rust supervises slots independently. After three restarts in a minute, another failure disables that slot until worker replacement. If heartbeats fail during activation, check the lease and recover under the recorded policy. Test whether other pools continue serving separately from readiness for a build switch.

Activation locks the same deployments row that claims read with FOR SHARE. Session heartbeats publish warm capacity. PostgreSQL determines admission. Notifications accelerate detection. Old sessions enter DRAINING and their attempts continue past the warning threshold. To roll back, warm a compatible build and activate with the latest generation and a fresh key. Preserve schema extensions while attempts remain open.

## Automatic capacity · 22 December 2026

Keep pool sizing in the Rust supervisor. A single planner uses the journal catalog and host or container budgets for the read-only preview and startup. It preserves fixed settings and budgets lazy executors at their eventual capacity. Automatic pools share the existing bounds of 16 slots per pool and 32 per worker. The plan is local to one supervisor. Avoiding shared storage for load samples keeps the algorithm independent of the journal backend.

Use a bounded set of processes and offers. The scheduler can withhold future claims, drain idle executors and wake them on renewed demand. A busy attempt always counts against the pool. Reusing the existing executor drain protocol preserves teardown and lease ownership. Keep at least one executor eligible in each healthy automatic pool. A worker restart picks up revised ceilings.

A fixed multiplier per CPU missed memory limits and nested request concurrency. The [order benchmark](../../examples/benchmark/orders/slot-results.json) favored four processes with two slots each at eight-slot capacity when memory permitted. Reconsider these heuristics if larger payloads, native thread pools or repeated memory pressure produce excessive delays. To roll back, drain and restart with a fixed pool configuration. No journal migration or protocol change is required for sizing.
