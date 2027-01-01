# Managed message sources

## Decision

Use the existing worker session and deployment to own RabbitMQ consumers. A trusted Python application exports a versioned declarative plan and the registered signal shapes. The Rust worker installs the same plan used by the offline command. Instance configuration is mutable, the plan for an existing name and version is immutable. A standalone worker reads an exported manifest and has no executor slots.

The service must authorize management actions. Trusted worker bindings restrict scope, endpoint, credential source and target workflow. A versioned file reference keeps key management outside the journal. For inline credentials the native helper seals the username and password with age before they reach the SQL client. The authenticated container binds the credential to the scope, ID, endpoint and version. Keep private identities outside PostgreSQL and available to every eligible replacement.

A worker validates the local policy once. It registers public selectors and targets, leaving credential and TLS file paths on the host. The database uses the same selector for activation, assignment and delivery. It returns the selected rule index with the assignment. The worker verifies that rule locally before opening a file or connecting. This prevents a less specific rule or an unrelated broker from contributing targets. Registration compares the full plan with the published catalog before storing its name and version.

PostgreSQL serializes changes of the active deployment, session, instance and reader with signal delivery. The journal checks the full ownership token while holding the relevant locks. The transaction uses the existing direct signal operation or the V13 address and receipt procedure. A filter miss bypasses journal dispatch. The scheduler reads a registry revision and a count of unowned or expired assignments. A clean release also changes that count. If a candidate remains, workers with spare capacity retry with jitter to recover from a missed notification or a row skipped under contention. Renewals update all valid assignments in a batch and the supervisor compares the returned set.

A reader uses one channel and at most one unsettled delivery. Enforce the credit at the broker before consuming. Keep network I/O on Tokio and acquire a bounded compute permit before submitting JSON and expression work. A handler retains its channel generation through settlement. An individual ACK follows commit. Losing the ACK can cause redelivery. Stable business keys and sufficiently long receipt retention are essential. A graceful close waits for RabbitMQ's reply before releasing ownership. Otherwise the lease expires.

## Alternatives and consequences

A Python callback per delivery would require an executor, an IPC hop and a way to restrict arbitrary callback effects. A separate router service would add another deployment, failover mechanism and trust boundary. Keeping ownership in the journal adds writes per active assignment at renewal time. The conservative prefetch bounds memory and isolates hot sources, but also limits single-queue throughput to one outstanding commit. Reconsider higher credits after measuring single-queue demand and testing independent settlement, memory pressure and failover under larger windows.

The RabbitMQ driver uses `amq-protocol` for frame parsing, serialization and negotiation and `rustls` for TLS. The transport checks frame lengths before reading a frame and drains oversize bodies without allocating the advertised body size. Revisit the transport when a higher-level client can enforce these limits before assembly and preserve individual delivery handles during shutdown.

This implementation supports AMQP 0-9-1 only. Add drivers behind the source interfaces and declare progress semantics explicitly. Ordered checkpoints need tests for processing gaps, revocation and ownership changes before advertising support.

## Placement during a rollout

V15 preserves the published V14 checksum. PostgreSQL chooses the most specific authorized binding before checking its advertised secret versions. Falling through to a wildcard would weaken an explicit restriction. The worker repeats the check locally before reading a file. Version labels come from trusted policy. Operators still need to verify mounts.

Activation checks coverage and counts the slots of each compatible ready session once. This catches definite shortfalls without computing an assignment graph during deployment. A subset of queues can still compete for too few compatible slots. Monitor the journal-wide `awaiting_owner` gauge and reconsider a placement solver if this occurs in practice.

## Application-owned credentials

V16 adds an optional provider name to a secret reference. PostgreSQL and the local policy both match it before resolution. Only the deployed application registers code. A subscription cannot specify an import target, a database query or a key path. This keeps the application's storage schema and password decryption outside Queuecumber.

A provider requires Python on the reader. A short-lived process per connection keeps credentials out of the workflow executor pool and avoids a persistent interpreter for idle queues. Serializing launches bounds memory during reconnects at the cost of slower recovery with expensive imports. The provider is trusted code with the worker's privileges. File and inline references retain native-only operation.

## Follow-up

[Interface improvements](managed-subscriptions-interface.md) cover readiness checks, input validation and offline diagnostics. The document also records open questions about repeated work and policy ergonomics.

## Rollback

Stop provisioning instances, pause enabled bindings and drain their owners. Check outstanding deliveries, retries and dead-letter queues. Reactivate the previous workflow build with its matching SDK and disable subscriptions on remaining workers. Leave the V14 through V16 objects in place and preserve V13 receipts. Keep the mounted identities until all encrypted records have been migrated or removed.
