# 005 · Management transaction boundaries

Accepted for PostgreSQL 15 on December 20, 2026.

Axum listens on loopback and limits request size, rate and concurrency. Rust handles SSE and one PostgreSQL listener per target. CLI commands use the same HTTP API. Embedded mode runs this server beside the supervisor on a separate port.

Axum compiles the embedded OpenAPI request schemas at startup. Rust authenticates each request, checks scope, validates payloads, and handles pagination, commands and streams. The PostgreSQL adapter uses separate bounded pools for the snapshot cache and each journal. A cancelled request discards its connection. A stream holds no connection between snapshots.

The application exports a data-only catalog from a trusted Python registry. The API can read a prebuilt file or run the exporter once on demand. Check each local registration against the journal. Client input never selects imports. A repeated manual start reads its committed receipt in Rust. A new manual start uses a short-lived Python process because the registered callback receives a psycopg connection. It takes the advisory lock, checks for a concurrent receipt and writes the start, application change, audit and receipt in one transaction. Losing the response is safe to retry with the same key.

The gateway loads named API keys, roles and exact scopes at startup. CLI clients use Bearer credentials. Browsers exchange a key for a signed, 30-minute HttpOnly cookie. Validate Origin at login and Origin plus CSRF for cookie writes. The signing key depends on a server secret and the API key. Replace or remove the key and restart all replicas to revoke it. Sign-out clears the local cookie. A critical UI install changes a shared session epoch. The cache journal holds offline snapshots only.

Sign each ten-minute cursor against the subject, scope, route and filters. Read pages in read-only transactions. Combine the command outcome and idempotency keys in the existing audit row. Discard replay data after the receipt retention period, then purge eligible audit rows under the longer audit policy. Intersect permissions with the server's cluster allowlist at admission. Already admitted transactions may finish after revocation. Commit receipt, audit and run change in the same database. Lease outbound deliveries after commit. Recipients deduplicate event_id.

PostgreSQL writers use `pg_try_advisory_xact_lock(17439003)` to coalesce overlapping `qc_changes` hints. In a separate eight-worker diagnostic, unconditional history notifications coincided with 2,105 long waits on the same PostgreSQL object lock. Omitting only these management notifications eliminated those waits. We keep the channel for low-latency updates and let only one overlapping writer send a hint. Other writers can still commit their history, failure outbox rows and worker wakeups. If the sending transaction rolls back or commits too early, a concurrent change can miss its hint. The periodic refresh remains mandatory. Revisit this decision if visibility latency under contention exceeds the refresh budget. Restore the earlier trigger with its matching journal snapshot to undo coalescing.

LISTEN signals a reread. A watch buffer coalesces changes. After reconnect or a revision gap send reset and a fresh snapshot. Contiguous detail revisions need only changed. A one-second check covers lost signals and revocation. Cache multi-cluster views per subject and scope. Refresh unchanged snapshot timestamps every five seconds.

## Alternatives and rollback

A separate command store would require coordination with engine commits. Calling a user hook after commit could leave an accepted start without its application record. Keep the hook transaction local to its database. Rust validates the exported SDK wire types. Python also constructs the actual input object before calling the hook.

Disable UI and delivery, unset QUEUECUMBER_EMBED_UI and account for existing receipts and outbox records. The unpublished native baseline requires a fresh journal. To stop notification writes completely, remove the management_event trigger in a separate migration and preserve audit records.
