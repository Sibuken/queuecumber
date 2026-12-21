# Executor boundary and journal adapters

## Decision

The worker and its trusted Python child ship together. Protocol 2 carries ordered commands and a step-indexed answer map as UTF-8 JSON in one Protobuf activation. Rust validates the revision, order and event shapes and projects only fields needed by the SDK. Python compares commands with the running application, including registrations. The outbound command list uses one JSON field in the Protobuf completion. Rust validates it with the same command projection, requiring current registrations for new calls and preserving historical registrations on replay. The handler fingerprint binds the route and input schema. Tokens, completion outcomes and control messages remain typed Protobuf fields. Reject older peers during registration.

Python timestamps and redacts log entries at the call site. A single bounded sender feeds a dedicated stream. Rust owns stdout, per-attempt snapshots, retries and OTLP. Each destination can stall or lose data without holding an executor control message or a journal transaction.

## Alternatives and rollback

Reconstructing typed history in both languages duplicated the command mapping. Sharing the control socket would couple heartbeats to telemetry. Revisit the single activation when paged replay is needed, and measure encoding cost before changing codecs. Roll back both processes together after draining workers. The persisted history format is unchanged.

## Extending storage

The original selector required editing a match for every capability and selected PostgreSQL unconditionally for the sender. During the receiver walkthrough a provider that only accepted starts needed unrelated worker, reporting and migration branches. The core now exposes a provider trait with explicit unsupported operations. The binary links a list of providers, selected independently for journal and business outbox. Cargo features control which drivers enter the binary. An API adapter chooses a trusted transaction module or disables manual starts.

A runtime plugin ABI would add a second compatibility boundary. Reconsider it if independently installed providers become a deployment requirement. To roll back, drain any new providers and deploy the previous binary with its matching SDK and storage. Switching a provider setting never copies in-flight work.

## Worker contract after the Redis walkthrough

A receiver-only adapter left PostgreSQL command dispatch, untyped session state and fixed lease intervals in the scheduler. The public Journal contract now exposes typed claims, owner tokens, admission, renewal policy, permit decisions and completion acknowledgements. Driver-specific function names, connection routing, SQL and retry rules belong to PostgreSQL. History, handler definitions and workflow decisions still contain versioned JSON. Each lab specifies its own full Compose file to avoid inheriting database credentials and dependencies from the default lab.

The one-order fixture checks native worker wiring and stale owners without a driver. It provides no persistence or failover guarantees. A real Redis implementation must pass the shared suite plus separate consumer recovery, persistence and primary failover experiments before being advertised.

## Rate permits

A single request can span multiple attempts to contact the journal. Keep the same correlation ID while retrying. The supervisor owns timing, bounded storage calls and cancellation. The Python loop continues to report progress and receives a single final decision. Preserve partial frames when a waiting permit becomes ready. A cancelled wait cannot refund a permit that the journal already granted.

Revisit compact command encoding if frame size or timer serialization becomes a measured bottleneck. A timer costs more bytes than its Protobuf form. Measure the complete worker path before making throughput claims.
