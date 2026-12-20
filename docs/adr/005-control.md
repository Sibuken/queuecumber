# 005 · Management transaction boundaries

Accepted for PostgreSQL 15 on December 20, 2026.

Axum listens on loopback and limits request size, rate and concurrency. Rust handles SSE and one PostgreSQL listener per target. CLI commands use the same HTTP API. Embedded mode runs this server beside the supervisor on a separate port.

Each target has a sequential channel to a local Python process. Common operations use their own channel. Anonymous stdin and stdout pipes carry messages. Kill the process on channel failure so a delayed reply cannot reach another user. Python reads the image's OpenAPI and trusted application registry and uses SDK types. Client input never selects imports. Manual start handlers write only locally in the supplied transaction and must keep stdout clear.

Replicas read sessions, grants and the last safe snapshot from QC_AUTH. Loss of that store closes management access. Intersect permissions with the server's cluster allowlist at admission. Already admitted transactions may finish after revocation. Commit receipt, audit and run change in the same database. Lease outbound deliveries after commit. Recipients deduplicate event_id.

LISTEN signals a reread. A watch buffer coalesces changes. After reconnect or a revision gap send reset and a fresh snapshot. Contiguous detail revisions need only changed. A one-second check covers lost signals and revocation. Cache multi-cluster views per subject and scope. Refresh unchanged snapshot timestamps every five seconds.

## Alternatives and rollback

A separate command store would require coordination with engine commits. Reimplementing Python type checks in Rust would duplicate application rules. Sequential channels bound connection use but can delay reads. Aggregate waits accumulate across targets. Measure queueing and rereads before introducing a bounded pool with shared identical reads.

Disable UI and delivery, unset QUEUECUMBER_EMBED_UI and account for existing receipts and outbox records. Older workers can use the additive migration. To stop notification writes completely, remove the management_event trigger in a separate migration and preserve audit records.
