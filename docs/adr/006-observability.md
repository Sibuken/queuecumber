# 006 · Diagnostics and dashboard delivery

Accepted on December 20, 2026.

Synchronous export ties execution time to collector availability. Executors use separate bounded queues, report drops and correlate messages with attempts through call context. Metrics and batched cleanup use a separate PostgreSQL connection. Derive intervals from recorded events and attempts. Telemetry loss cannot change run outcomes.

Bundling assets in the binary would require process replacement for UI fixes. The server follows the current pointer, verifies the manifest and files and serves UI and API on one origin. Supply the installer with a trusted hash independently. Revoke all sessions for critical updates.

Revisit buffering and storage after sustained increases in drops, cleanup latency or database load. Guaranteed diagnostic delivery would require a durable queue.

To roll back, reinstall a compatible safe bundle by verified hash. If no version is safe, unset QUEUECUMBER_UI_DIR and restart the API. Remove OTEL_EXPORTER_OTLP_TRACES_ENDPOINT and restart the executor to disable tracing. Session revocation and history deletion are irreversible.
