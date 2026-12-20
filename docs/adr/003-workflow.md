# 003 · Recovering composed Python workflows

Accepted for PostgreSQL 15 on December 20, 2026.

## Decisions

Command position follows call order and, inside a group, branch index. Replay compares operation, path, normalized input, window, compensation policy, schema and registration ID. The ID covers immutable activity policy. PostgreSQL row metadata is excluded. One local registration exists per name. Introduce a new name for incompatible changes and keep the old handler.

Record the decision, deferred compensations and next command together. A child commits completion on its own row. An empty outcome on the link to a closed child represents pending delivery. Under the parent lock, fill only empty outcomes. Check WAIT both when recording closing intent and on delivery. When starting a branch lock the parent before the child. Keep commands outside the group window ineligible until capacity opens.

Updating the parent in the child completion transaction would reverse lock order. Keeping a coroutine alive through the wait would consume the only slot. Durable links tolerate repeated delivery and missed notifications. Measure pending-link scans and full-history frame sizes under load.

Keep the original workflow error in closing intent through compensation. Under STOP, operator resume retries the current position with the original effect ID. Under CONTINUE, failures stay visible. Keep uncertain effects open for review if retry is unsafe. Attempt timeout or missing application heartbeat stops local execution. PostgreSQL checks ownership before accepting a result.

## Compatibility and rollback

Apply functions and extensions for 001–003 in one transaction under a shared migration lock. Restore old registrations from the unchanged catalog. Preserve schemas and registration IDs across compatible changes. Upgrade all eligible workers before enabling new commands. To roll back, stop starts, finish or isolate active histories that use new commands and restore a compatible build. Keep the extra tables and history. Reconcile external effects separately after database restoration.

## Test boundaries

Tests use trusted Python and a local PostgreSQL role. Determinism checks restrict operations without sandboxing untrusted code. Messages fit one 8 MiB frame. Some tests adjust queue, retry and workflow deadlines in the test database. Build switching uses one image with distinct compatible worker identities. Replay tests cover code changes. T402 exercises distributed reservations and retention of quotas during uncertain effects.
