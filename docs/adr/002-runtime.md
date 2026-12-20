# 002 · Executors and build changes

Accepted for PostgreSQL on December 20, 2026.

A warm Python process serves one slot. Pool capacity equals its process count, so a stalled event loop identifies one affected attempt. Routing follows the registered pool. Synchronous handlers use one dedicated executor thread. Reconsider concurrent coroutines per process after measuring memory and latency under mixed load. This would require routing acknowledgments by correlation ID and tracking each lease independently.

Rust supervises slots independently. After three restarts in a minute, another failure disables that slot until worker replacement. If heartbeats fail during activation, check the lease and recover under the recorded policy. Test whether other pools continue serving separately from readiness for a build switch.

Activation locks the same deployments row that claims read with FOR SHARE. Session heartbeats publish warm capacity. PostgreSQL determines admission. Notifications accelerate detection. Old sessions enter DRAINING and their attempts continue past the warning threshold. To roll back, warm a compatible build and activate with the latest generation and a fresh key. Preserve schema extensions while attempts remain open.
