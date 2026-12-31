# Managed message sources

## Decision

Use the existing worker session and deployment to own RabbitMQ consumers. A trusted Python application exports a versioned declarative plan and the registered signal shapes. The Rust worker installs the same plan used by the offline command. Instance configuration is mutable, the plan for an existing name and version is immutable. A standalone worker reads an exported manifest and has no executor slots.

The service must authorize management actions. Trusted worker bindings restrict scope, endpoint, credential source and target workflow. A versioned file reference keeps key management outside the journal. For inline credentials the native helper seals the username and password with age before they reach the SQL client. The authenticated container binds the credential to the scope, ID, endpoint and version. Keep private identities outside PostgreSQL and available to every eligible replacement.

A worker validates the local policy once. It registers public selectors and targets, leaving credential and TLS file paths on the host. The database uses the same selector for activation, assignment and delivery. It returns the selected rule index with the assignment. The worker verifies that rule locally before opening a file or connecting. This prevents a less specific rule or an unrelated broker from contributing targets. Registration compares the full plan with the published catalog before storing its name and version.

PostgreSQL serializes changes of the active deployment, session, instance and reader with signal delivery. The journal checks the full ownership token while holding the relevant locks. The transaction uses the existing direct signal operation or the V13 address and receipt procedure. A filter miss bypasses journal dispatch. A single scheduler hint recovers missed notifications. Renewals update all valid assignments in a batch and the supervisor compares the returned set.

A reader uses one channel and at most one unsettled delivery. Enforce the credit at the broker before consuming. Keep network I/O on Tokio and acquire a bounded compute permit before submitting JSON and expression work. A handler retains its channel generation through settlement. An individual ACK follows commit. Losing the ACK can cause redelivery. Stable business keys and sufficiently long receipt retention are essential. A graceful close waits for RabbitMQ's reply before releasing ownership. Otherwise the lease expires.

## Alternatives and consequences

A Python callback per delivery would require an executor, an IPC hop and a way to restrict arbitrary callback effects. A separate router service would add another deployment, failover mechanism and trust boundary. Keeping ownership in the journal adds writes per active assignment at renewal time. The conservative prefetch bounds memory and isolates hot sources, but also limits single-queue throughput to one outstanding commit. Reconsider higher credits after measuring single-queue demand and testing independent settlement, memory pressure and failover under larger windows.

The RabbitMQ driver uses `amq-protocol` for frame parsing, serialization and negotiation and `rustls` for TLS. The transport checks frame lengths before reading a frame and drains oversize bodies without allocating the advertised body size. Revisit the transport when a higher-level client can enforce these limits before assembly and preserve individual delivery handles during shutdown.

This implementation supports AMQP 0-9-1 only. Add drivers behind the source interfaces and declare progress semantics explicitly. Ordered checkpoints need tests for processing gaps, revocation and ownership changes before advertising support.

## Follow-up

[Interface improvements](managed-subscriptions-interface.md) cover readiness checks, input validation and offline diagnostics. The document also records open questions about repeated work and policy ergonomics.

## Rollback

Stop provisioning instances, pause enabled bindings and drain their owners. Check outstanding deliveries, retries and dead-letter queues. Reactivate the previous workflow build with its matching SDK and disable subscriptions on remaining workers. Leave the additive V14 objects in place and preserve V13 receipts. Keep the mounted identities until all encrypted records have been migrated or removed.
