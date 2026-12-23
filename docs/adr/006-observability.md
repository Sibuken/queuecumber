# 006 · Diagnostics and dashboard delivery

Accepted on December 20, 2026.

Synchronous export ties execution time to collector availability. Executors redact messages and use a bounded sender on a dedicated stream. The Rust worker maintains bounded log snapshots, emits stdout records and sends OTLP spans independently. See the [executor boundary](native-executor-boundary.md). Metrics and batched cleanup use a separate PostgreSQL connection. Derive intervals from recorded events and attempts. Telemetry loss cannot change run outcomes.

Bundling assets in the binary would require process replacement for UI fixes. The server follows the current pointer, verifies the manifest and files and serves UI and API on one origin. Supply the installer with a trusted hash independently. For critical updates change the session epoch in the shared panel directory before publishing the new pointer. Each gateway checks it when verifying browser cookies, including stream refreshes. API keys are rotated separately.

Revisit buffering and storage after sustained increases in drops, cleanup latency or database load. Guaranteed diagnostic delivery would require a durable queue.

To roll back, reinstall a compatible safe bundle by verified hash. If no version is safe, unset QUEUECUMBER_UI_DIR and restart the API. Remove OTEL_EXPORTER_OTLP_TRACES_ENDPOINT and restart the worker to disable tracing. Session revocation and history deletion are irreversible.

## 2026-12-23 · Bound the journal copy of attempt logs

A fixed TTL allows bursts to retain several days of logs. Store a shared byte budget in the journal and measure serialized JSON. A physical relation size includes reusable space and can stay high after cleanup. Per-worker quotas would change with the replica count. Statement triggers maintain striped byte deltas in the same transaction as the payload. This avoids scanning all entries on each check and reduces contention on one counter.

The coordinator uses two thresholds and a persistent cursor to bound work per transaction. Keep active attempts, prefer retaining failures, and retain an empty marker until TTL cleanup so late snapshots cannot recreate cleared text. A zero budget turns off new journal copies. Reconsider partitioning if markers dominate storage or sweeps cannot keep up. Raising the budget stops further pressure once usage falls below the low threshold. Removing old messages is irreversible.
