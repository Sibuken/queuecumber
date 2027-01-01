# Operate RabbitMQ readers

Use a native build with the default `source-amqp` feature and PostgreSQL migration V16 or later. Apply [V17](../backend/migrations.md) for lower lease write volume. A [published definition](../reference/subscriptions.md) describes the queue and rules. Workers also require an explicit policy covering the instance, its secret and allowed workflow targets. Plan for one AMQP connection per running instance.

Event starts, including the disk example below, require [V18](../backend/migrations.md). Use a new definition version when adding an action.

## Prepare a deployment

1. Back up the journal and retain access to all identities needed to restore encrypted credentials. Provision a durable RabbitMQ queue, a dead-letter exchange and a destination queue. Give the worker permission to check and consume the existing queue. The worker never declares new topology.
2. On the trusted application host, choose a build with `QUEUECUMBER_BUILD`. Set the journal owner's direct `QUEUECUMBER_LISTEN_DSN`. Publish the definitions with the workflow catalog and export the same build. For the [disk example](../examples/managed-subscriptions.md), run

```bash
export QUEUECUMBER_APP=examples.managed_subscriptions:app
queuecumber db migrate
queuecumber db sql roles | psql "$QUEUECUMBER_LISTEN_DSN" -v ON_ERROR_STOP=1
queuecumber catalog export > catalog.json
```

3. Grant the trusted service membership in `qc_subscription_admin` and the worker membership in `qc_worker`. These roles span tenants. Keep them out of tenant applications. Set both `QUEUECUMBER_DSN` and the direct listener DSN to worker connections before starting a worker. Deploy exported manifests and policies as trusted, read-only files.
4. Configure the SDK's `authorize(namespace, tenant, action, target)` callback. Subscription management requires a positive result. Check the tenant, caller and requested action. The service authorizes `subscriptions.upsert`, `get`, `list`, `remove`, `pause`, `resume`, `restart`, `sync` and `remove_missing` with the same prefix. Definition checks use `subscriptions.definition` and `name@version`. Signal checks use `subscriptions.signal` and the workflow name. For `subscriptions.connection`, compare the target with `connection.authorization_target(source_id)` computed from trusted configuration. This checks the ID, endpoint, credential mode, reference and version together. Inline credentials expose only their mode and version. List and set operations require the appropriate scope-wide permission.

Authorize `subscriptions.validate` for the source ID together with the definition, connection and action grants. A filtered list checks `subscriptions.definition`, `subscriptions.list` and per-item `subscriptions.get` only. A read-only operator can inspect a definition without permission to start its handlers.

For each fixed start handler, authorize `subscriptions.start` with its workflow name. Grant `disks.import` separately from `disks.attach`. On the worker, `targets` permits signals and `start_targets` permits starts. Omit an unused list. The selected binding must allow every start target in the definition. A signal-only replica cannot claim it.

## Pin the endpoint and secret

This policy permits only the east instance. The trusted secret file contains a JSON object with string fields `username` and `password`. Use a separate service account per broker. Grant access only to authorized worker replicas. The worker reads the file again on reconnect.

```json
{
  "bindings": [{
    "namespace": "cloud",
    "tenant": "storage",
    "name": "disks",
    "id": "east",
    "queue": "default",
    "targets": ["disks.attach"],
    "start_targets": ["disks.import"],
    "endpoint": {
      "host": "east.example.org",
      "port": 5671,
      "virtual_host": "/",
      "tls_profile": "default"
    },
    "tls_roots": "/run/trust/rabbit-ca.pem",
    "secret_id": "east",
    "versions": {"one": "/run/secrets/east-one.json"},
    "wait_ms": 1500
  }]
}
```

The queue field in the binding selects `QUEUECUMBER_QUEUE`. The RabbitMQ queue comes from the published definition. The hostname, port, virtual host and TLS profile must all match the SDK connection. The worker verifies the certificate chain and hostname. Omit `tls_roots` for the bundled public roots. Only an isolated development lab should set both `tls_profile="local"` and `allow_plain=true`.

PostgreSQL checks the namespace, tenant, definition, worker queue, endpoint and credential together when it chooses a worker. For the same connection, an exact instance ID takes precedence over `id: "*"`. Only the selected rule grants workflow targets. For example, if the wildcard allows `disks.attach` and the matching `east` rule only allows `disks.check`, messages from `east` cannot signal `disks.attach`.

Use one rule for each combination of selectors and credential kind. Duplicate rules at the same priority, unknown fields and a `wait_ms` value outside 0–30,000 prevent worker startup. A missing match leaves the instance waiting for an eligible worker. The journal stores public selectors and targets. Paths to credentials, private identities and trust roots stay on the worker.

Start a separate reader fleet with the exported catalog. File and inline credentials work without Python on the worker.

```bash
export QUEUECUMBER_CATALOG_FILE=/srv/app/catalog.json
export QUEUECUMBER_SUBSCRIPTION_POLICY=/run/config/subscriptions.json
export QUEUECUMBER_SUBSCRIPTION_CAPACITY=20
queuecumber worker start --subscriptions-only
```

Use ordinary `queuecumber worker start` with the same policy for a combined worker. It can load the application if the catalog file is omitted. A subscriptions-only worker exposes no workflow slots. Keep workflow executors available separately. Omit the policy or set `QUEUECUMBER_SUBSCRIPTIONS=0` on replicas that should only execute workflows. A standby replica receives no assignments.

In the authorized service, install the matching instance. Keep the same source ID when changing credentials.

```python
from queuecumber.subscriptions import RabbitMQ, SecretRef

connection = RabbitMQ.Connection(
    host="east.example.org",
    credentials=SecretRef("east", version="one"),
)
result = await client.subscriptions.upsert(
    "east",
    subscription=events,
    connection=connection,
    generation=1,
)
```

Check `await client.subscriptions.get("east")`. When the revision matches and state is RUNNING, switch the publisher or retire the previous consumer. Avoid two independent consumers processing the same queue during migration.

## Read credentials from an application database

If your application already stores a username and an encrypted password, keep the existing table and key. Register a provider on the worker's trusted app. In this example, `accounts` is your repository and `decrypt_password` is your existing decryption function. Only the password needs decryption.

```python
from queuecumber.subscriptions import (
    Credentials,
    RabbitMQ,
    SecretRef,
    SecretRequest,
    SecretUnavailable,
)


@app.secret_provider("application")
async def resolve_credentials(ref: SecretRequest) -> Credentials:
    try:
        row = await accounts.get_credentials(
            namespace=ref.namespace,
            tenant=ref.tenant,
            source_id=ref.source_id,
            secret_id=ref.id,
            version=ref.version,
        )
    except TimeoutError as exc:
        raise SecretUnavailable from exc
    if row is None or row.host != ref.host or row.virtual_host != ref.virtual_host:
        raise PermissionError
    return Credentials(
        username=row.username,
        password=decrypt_password(row.encrypted_password),
    )


connection = RabbitMQ.Connection(
    host="east.example.org",
    credentials=SecretRef("rabbit-east", provider="application", version="2"),
)
```

Pass this connection to the same `upsert` call above. The journal stores the provider name, secret ID and version for the credential. The worker checks the endpoint, including port and TLS profile, against its policy before calling the provider. Keep all other binding fields above and replace the secret settings with these fields.

```json
{
  "provider": "application",
  "secret_id": "rabbit-east",
  "versions": ["1", "2"]
}
```

Install the SDK, your application and its dependencies in the worker's Python environment. Put that environment's `python` on PATH and set `QUEUECUMBER_APP=myapp.subscriptions:app` even with an exported catalog and `--subscriptions-only`. The native-only image lacks Python. Use a trusted, importable module. Give it read access to the relevant rows through an application setting such as `APPLICATION_DSN` and mount the existing private key. The helper does not inherit `QUEUECUMBER_DSN` or `QUEUECUMBER_LISTEN_DSN`. Never log the result or pass keys in subscription metadata.

The worker checks registered names at startup. Each connection or reconnect runs the provider in a short-lived Python process with a private reply pipe. Initialize resources inside the call, independently of workflow startup hooks. Calls run one at a time per worker with a five-second process deadline and an 8 KiB JSON reply limit. Slow imports can delay opening several queues. Message delivery stays in Rust.

Raise `SecretUnavailable` for a temporary outage or a version still propagating. This and a process timeout trigger `RECONNECTING`. Other exceptions or invalid credentials returned by the provider cause `FAILED` with code `credentials`. For rotation, allow the new version on eligible workers, update the application record, then upsert the new reference and increment the generation if used. Wait for the applied revision before retiring the previous version.

## Rotate credentials

For a file-backed `SecretRef`, stage the next file and policy on enough replicas to serve the affected queues. A worker advertises the version names in its policy. File paths and contents stay local. If A advertises only `v1` and B advertises `v2`, B can claim the new `v2` assignment. With no compatible replica the subscription waits for an owner. An exact binding takes precedence over `*`. Check the file before switching. Advertising a missing or unreadable file can still cause `FAILED` with code `credentials`.

Restart workers that need the updated policy. Upsert the new version and advance any external generation. Wait for the new applied revision before revoking the old login. A metadata change or a compatible rule change can reuse the connection. A credential or endpoint change reopens only that instance.

Install the SDK and the `queuecumber` executable together in the same virtual environment. The SDK runs the helper from that interpreter’s scripts directory and supplies the secret over standard input. Pass only a host name or IP address as `host`. A broker URL can carry a password and will be rejected.

For credentials supplied directly by a trusted service, set `inline: true` in the matching policy binding and use `InlineCredentials(username, SecretStr(password), version)`. Import `SecretStr` from `queuecumber.settings`. Generate a recipient once on a protected host.

```bash
queuecumber subscriptions keygen /run/secure/reader.key
```

The command writes a new private identity file and prints only the public recipient in JSON. Set `QUEUECUMBER_SUBSCRIPTION_RECIPIENT` to the recipient string in the service. In the top-level worker policy, set `identities` to a map from that string to a mounted identity path. The SDK sends credentials over private stdin to the installed native helper. The journal stores an age container bound to namespace, tenant, instance ID, endpoint and version. A different password under an unchanged version is ignored.

For key rotation, distribute both identities, switch senders to the new recipient, then run the following command as the journal owner with the new recipient selected. The command commits batches of up to 32. Repeat after interruption until it reports zero rotated. The configuration revision stays unchanged.

```bash
queuecumber subscriptions rotate-key /run/secure/old-reader.key
```

Test restoration on a replacement replica. Keep old identities available to the backup recovery process until all backups needing them expire.

## Diagnose and recover

| Observation | Action |
| --- | --- |
| STOPPED and awaiting_owner | Check active build, queue, exact binding, capacity, worker readiness and policy. |
| RECONNECTING | Check network and RabbitMQ availability. Jittered retry grows from 0.5 to 30 seconds. Other instances keep running. |
| FAILED with tls, credentials, authentication, queue or forbidden | Fix trust, credentials, permissions or topology. Reapply a changed configuration or call `restart` with a saved request UUID. The same UUID will not reopen twice. |
| FAILED on a held message | Inspect the upstream event. Correct the producer, route to quarantine or publish compatible rules before reopening. The unacknowledged delivery can return. |
| Unexpected repeats | Check original event IDs, workflow guards and retention. Keep source identity, target, payload and schema stable across retries. |

The default unmatched policy acknowledges the delivery without SQL. The default invalid policy holds the reader. Explicit `reject` sends a negative disposition without requeue. RabbitMQ may discard it without a configured dead-letter route. A missing recipient waits only when `wait_ms` is configured, up to 30 seconds. An ambiguous address, changed guard or conflicting repeat uses the invalid policy.

The reader sends an individual ACK on the original channel after journal commit. If the process dies in between, RabbitMQ may redeliver. Direct signals deduplicate per run. Workflow-addressed receipts prefer the original recipient, even after closure. By default they become eligible for removal after closure and 90 days from acceptance. Cover the entire replay and dead-letter window. When changing address, guard, key, schema or payload semantics, use a separate stream or drain the backlog and finish the replay window first.

### Monitor event starts

| Counter | Meaning |
| --- | --- |
| `queuecumber_subscription_started_total` | Reader saw a newly committed run |
| `queuecumber_subscription_start_duplicate_total` | Prior run confirmed for the same key and input |
| `queuecumber_subscription_start_conflict_total` | A different request reused a key |
| `queuecumber_subscription_resource_conflict_total` | A resource lock rejected the start or the quota configuration conflicted |
| `queuecumber_subscription_invalid_scheduling_key_total` | The scheduling key was empty or over 1024 UTF-8 bytes |
| `queuecumber_subscription_start_denied_total` | Journal denied the target |
| `queuecumber_subscription_start_write_error_total` | Write failed or commit result was uncertain. Reader retries without ACK |

These per-process counters contain no message IDs or input. Verify totals against the journal after a crash. A lost commit response may only appear as a duplicate on retry. Monitor the command backlog separately when executors are offline.

## Monitor, drain and roll back

Check `/readyz` and `/metrics`. Compare `queuecumber_subscription_received_total` with accepted, ignored, rejected and failed outcomes. Unknown ACK outcomes can cause repeats. The commit and ACK histograms measure microseconds from receipt to the local commit response and to the socket write respectively. Inspect instance status for owner, epoch, applied revision, connection time and safe error category.

The `queuecumber_subscription_awaiting_owner` gauge counts enabled subscriptions with a missing or expired lease, excluding `FAILED`. Every replica observes the same journal. Use the maximum across replicas per journal. If the gauge stays positive, check spare slots, secret versions and policy restrictions.

The scheduler scan detects released assignments even after a lost `NOTIFY`. While rows remain unowned, each worker with room retries a claim after a randomized 5–9 second delay. This also covers rows skipped under lock contention. An empty registry triggers no periodic claims.

Use the gauges `queuecumber_subscription_opening`, `queuecumber_subscription_projecting`, `queuecumber_subscription_inflight` and `queuecumber_subscription_inflight_bytes` to see opens, concurrent projections, active handlers and their body bytes. The last two return to zero when handlers finish or are cancelled. They exclude driver buffers and the socket. A worker runs at most two projections in parallel, or one when configured with less than two cores. The planner reserves up to 64 MiB from the memory budget before expanding automatic executor pools. With unknown memory it caps assignments at eight. Check the effective capacity and limiting reason in the worker plan.

### Size a busy queue

A worker supports up to 32 readers and eight simultaneous opens. By default each channel has one unsettled delivery. For independent events, set `concurrency=4` on `app.subscription(...)` in a new definition version. Values from 1 to 8 are supported, up to the source's `prefetch`. The reader uses that many broker credits. Each body is limited to 1 MiB and headers to 32 KiB. Budget separately for sockets, TLS and interpreter memory.

With multiple credits, a waiting signal can overlap a start on the same queue. Acknowledgements are individual and can arrive out of order. When one message triggers `hold`, work already admitted can still commit. Use one credit when delivery order matters. A full window of missing recipients still blocks the next message until a slot opens. The four journal dispatch connections per worker are shared across readers.

The widest definition in the installed catalog determines the memory reservation for each reader. With a full 64 MiB budget, widths 1, 4 and 8 allow up to 32, 8 and 4 readers per worker. The configured reader cap may lower these values. Preview with `queuecumber worker plan --json` using the intended policy and catalog. The preview loads the local definition file or exports the Python app, without opening AMQP channels or resolving credentials. Compare `subscriptions.capacity` to `queuecumber_subscription_capacity` at runtime. Allow spare capacity for failover.

Each reader worker opens at most five additional PostgreSQL connections on demand. One handles ownership and status. Four handle starts and signal delivery. At each successful lease check the worker releases delivery connections idle for at least 15 seconds, keeping the most recently returned one warm. Budget these separately from `QUEUECUMBER_DB_POOL_SIZE` and the listener. For example, ten reader workers can use up to 50 additional connections. Inspect `queuecumber_postgres_pool_capacity`, `queuecumber_postgres_pool_active` and `queuecumber_postgres_pool_wait_seconds` with the `subscription_control` and `subscription_dispatch` pool labels. Rising dispatch wait times alongside a growing broker backlog can indicate contention. Check database locks and available connection slots before adding readers.

Workers verify ownership every five seconds. With journal V17, PostgreSQL extends a valid lease to 30 seconds only when at most 16 seconds remain. Stable assignments normally receive one write every 15 seconds. The worker's renewed counter includes confirmations that require no update. The journal rejects stale writes after revocation. TCP connections can briefly overlap during a partition. SIGTERM stops admission first. The default reader drain budget is 30 seconds within the 50-second process termination budget. Allow time for database and broker cleanup. Do not rely on a DRAINED status when the database is unavailable.

Activation requires an eligible replica for every enabled subscription and enough total capacity. Each compatible ready session counts once. One worker with 20 slots cannot cover 100 subscriptions. Total capacity alone cannot guarantee placement for overlapping policies. Verify actual assignments after cutover.

Warm a new build with matching definitions and normal workflow capacity before activation. For rollback, pause affected bindings, drain readers, verify the broker backlog and activate the previous build. Leave the journal at its current revision. A V13-era worker can still execute ordinary workflows. It cannot own subscriptions.

[See measured throughput, memory use and takeover time](../guides/subscription-load.md).
