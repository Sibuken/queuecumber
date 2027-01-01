# Managed subscriptions

A definition describes which messages can start a workflow or signal an existing run. An instance binds that definition to a source ID, scoped credentials, metadata and an endpoint. Many instances can share one immutable definition. The [disk example](../examples/managed-subscriptions.md) contains a complete application.

## Declare a rule

Import `RabbitMQ`, `SecretRef`, `InlineCredentials`, `Instance` and the management exceptions from `queuecumber.subscriptions`. Use `app.subscription(name, version, source, on_invalid="hold", on_unmatched="ack")` with `RabbitMQ(queue, codec="json", prefetch=8)`. The queue must exist. Names, versions and instance IDs are 1–128 ASCII letters, digits, dots, underscores or hyphens. By default `on_conflict=None` inherits the invalid-message policy and `concurrency=1` preserves serial delivery. Read about [parallel delivery](../deployment/subscriptions.md) before increasing the limit.

Use `SecretRef("rabbit-east", provider="application", version="2")` with [an application credential provider](../deployment/subscriptions.md). Register an async function with `@app.secret_provider("application")`. It receives a `SecretRequest` and returns `Credentials`. Raise `SecretUnavailable` to retry. Omitting `provider` selects file lookup.

Add rules with `events.when(predicate).signal(T, signal_id=…, payload=…, workflow_id=…)`. Use exactly one of `workflow_id` and `run_id`. Only workflow addressing accepts an optional `expected_run_id`. Use the original run ID captured when the external operation began. A missing guard selects the current unique recipient. Explicit null and malformed guards fail validation. A guard cannot resolve multiple active recipients.

The first true predicate wins. Its projection must match a type declared by an authorized workflow. Use plain dataclasses, nested dataclasses, lists and strict JSON scalars. Keep fields required. A missing field, extra field or the wrong type invalidates the message. There is no fallthrough to a later rule. A failed signal never starts a workflow.

### Start one workflow per event

Use `.start(workflow, event_id=…, input=…)` when the event is independent of any pending operation. This requires journal V18 and a matching SDK and worker. The [disk example](../examples/managed-subscriptions.md) selects the provider from the trusted binding and projects only the identifiers needed for reconciliation.

```python
events.when(event["type"] == "disk.discovered").start(
    import_disk,
    event_id=required_text(event["event_id"]),
    input={
        "region": source.id,
        "project": required_text(event["project"]),
        "disk": required_text(disk_id),
    },
)
```

Register the workflow in the same app. Its name is fixed in the definition. Choose a handler without a Python `deduplication_key` callback. The reader runs no application code to compute the key. Use a nonempty string of up to 1024 UTF-8 bytes from the original message ID. A delivery tag changes on retry and one resource can produce several events.

The journal scopes the key by namespace, tenant, source ID and logical workflow name. Credentials, subscription revision, worker and channel can change. Keep the source ID stable across rotation and never reuse it for another producer. PostgreSQL verifies the owner and target, then records the key, typed input, run and first command in one transaction. RabbitMQ receives an ACK after commit even if all executors are offline. `wait_ms` applies only to signals.

An identical retry returns the original run ID internally, even after completion. A changed input under the same key is a conflict. Set `on_conflict="hold"` to stop the reader or `on_conflict="reject"` to send conflicts to a configured dead-letter exchange. By default conflicts follow `on_invalid`. The same policy handles conflicts with an active resource lock in `REJECT` mode. Empty scheduling keys, scheduling keys over 1024 UTF-8 bytes and projected strings containing a NUL character follow `on_invalid`.

The journal keeps one request key with the projected input per distinct event indefinitely by default. To bound retention, pass `deduplication_ttl=timedelta(days=90)` to `.start()` after importing `timedelta` from `datetime`. Choose a positive whole number of milliseconds up to 36,500 days. All rules for the same handler in one definition must agree. First acceptance fixes the expiry. A retry or a new definition version cannot extend it. After expiry the same event can start again, even before physical cleanup. This also applies if keys are deleted or a backup predating acceptance is restored. Allow for outages and manual replay from the dead-letter queue.

In a checkout you can inspect the projected input offline. `test` exposes values, so use synthetic data. `explain` reports the action and rule without the values. Neither method writes a run or checks live permissions.

```python
from examples.managed_subscriptions import events

body = {
    "type": "disk.discovered",
    "event_id": "first",
    "project": "team-a",
    "disk": "d-8",
}
preview = events.test(body=body, source_id="east")
assert preview["outcome"] == "start"
assert preview["workflow"] == "disks.import"
assert preview["event_id"] == "first"
assert preview["input"] == {"region": "east", "project": "team-a", "disk": "d-8"}
assert events.explain(body=body, source_id="east")["outcome"] == "start"
```

### Expressions

Import expressions from `queuecumber.expressions`. Read `msg.body`, `msg.headers`, `msg.routing_key`, `source.id` and `source.metadata`. Use `msg.body["disk.id"]` for one literal key containing a dot. Header values are arrays. Select a value with `.first()` and convert binary values explicitly.

Use parenthesized comparisons and `&`, `|`, `~`. Python's boolean operators would evaluate the declaration itself. `.exists()` distinguishes a missing path from JSON null. `coalesce` skips both while preserving false and zero. `if_else` and `match` evaluate only the selected branch. Use `parse_json`, `decode_base64`, `concat`, `lower`, `upper`, `as_int`, `as_float`, `as_bool` and `as_string` for explicit transformations.

Use `when` to select event kinds. A false predicate may ultimately acknowledge an unrelated message. A selected rule with invalid data must instead follow `on_invalid`. Use `require(value, check=condition)` on the projection. A false condition fails with `Required` without evaluating the value. A nonboolean condition is invalid. The original `require(value)` rejects missing and null values. `required_text(value)` also rejects empty and non-string values. It preserves whitespace and case. Both helpers accept method syntax.

```python
from queuecumber.expressions import msg, require, required_text

shipment_id = required_text(msg.body["shipment_id"])
state = require(msg.body["state"], check=msg.body["version"].version_matches("1.x"))
```

### Test without a broker

`events.export()` freezes the plan. To change it, publish a new version. `events.test` uses the native executable installed with the active Python interpreter and returns a start, signal, ignore or invalid result without consulting the journal. Pass optional `headers`, `routing_key` and `metadata` alongside the body. Keep production messages out of diagnostic files.

```python
from examples.managed_subscriptions import events

result = events.test(
    body={"type": "disk.ready", "event_id": "91", "disk": "d-7", "state": "READY"},
    source_id="east",
)
assert result["workflow_id"] == "disk/east/d-7"
assert result["signal_id"] == '["east","91"]'
```

For a standalone check, save the exported plan and a synthetic input containing `body` and `source_id` as JSON. Run `queuecumber subscriptions validate --plan plan.json` or `queuecumber subscriptions test --plan plan.json --input event.json`. Exit codes are 0 for success, 2 for an invalid delivery and 3 for a plan or invocation error. `PlanError` exposes the definition, path and code.

Use `events.explain` with the same arguments for a diagnostic without identifiers, headers, payloads or projected fields. For example, an unrelated event has no selected rule. The input below never evaluates the nested JSON parser.

```python
from examples.managed_subscriptions import events

report = events.explain(body={"type": "disk.deleted"}, source_id="east")
assert report["outcome"] == "ignore"
assert report["rule"] is None
assert report["json_parses"] == 0
```

Run `queuecumber subscriptions explain --plan plan.json --input event.json` for the same report and exit codes. `rule` is zero-based. `stage` identifies the input, predicate, event or signal ID, target or projection. On invalid input, use `code` and `path` to locate the failure.

When a rule fails, look for `operator`, the declared `field` when available and `reason`. A required value can be missing, explicitly null or rejected by a check. The original `path` remains available. Input values and source keys stay out of the report.

`nodes` counts expressions in the plan and `visits` counts actual node evaluations. `json_parses` and `parsed_bytes` count attempted nested parses and their input bytes. `json_reuses` counts uses of a previously decoded result within one delivery. The initial JSON decode is excluded.

`charged_visits` and `charged_bytes` track the v1 budgets of 8,192 node visits and 8 MiB. Logical work still counts when a result is reused. Check large representative fixtures even when they fit the 1 MiB body limit.

## Manage instances

Use the scoped, explicitly authorized `client.subscriptions` interface. All methods are asynchronous. Backends without the management capability raise `NotImplementedError`. Each mutation returns after the registry commits. Wait for state `RUNNING` and the matching `applied_revision` before treating the connection as ready.

A management handle keeps the namespace, tenant, backend and authorization callback it was created with. Use a separate client for each tenant. Pagination checks read access for each record and skips inaccessible IDs when filling a page.

| Method | Contract |
| --- | --- |
| `validate(id, subscription=…, connection=…)` | Check the proposed binding and available capacity without writing anything. Requires V18. |
| `upsert(id, subscription=…, connection=…, metadata=None, generation=None, …)` | Create enabled or replace the configuration. Preserve an explicit pause. A live instance keeps its definition name. Metadata contains only public values, up to 8 KiB. |
| `pause(id)`, `resume(id)` | Change desired state. An identical request has no effect. |
| `restart(id, request_id=…)` | Reopen an enabled or failed reader and resolve credentials again. A paused or removed reader raises `InvalidState`. |
| `remove(id, generation=None)` | Revoke ownership, delete the credential binding and retain the generation fence. The queue stays intact. A replacement gets a new incarnation. |
| `get(id)` | Return safe status. Missing, removed and unauthorized instances raise `NotFound`. |
| `wait_running(id, revision=…, timeout=…)` | Wait for an enabled reader at exactly this applied revision. Return its `SubscriptionStatus` snapshot. |
| `list(subscription=None, state=None, cursor=None, limit=50)` | Read 1–200 entries ordered by ID. Keep scope and filters unchanged when passing the next `cursor`. Filtering by definition returns its `set_revision`. |
| `sync(subscription=…, instances=…, request_id=…, remove_missing=False, expected_set_revision=None)` | Atomically reconcile at most 1,000 distinct IDs under one name. Returns created, updated, unchanged, removed and set_revision. |

Single-instance writes accept `expected_revision` and `request_id`. The result includes id, revision, generation, changed, desired_state and set_revision. Use revision zero for create-only and the previously read revision for a conditional update. A concurrent change raises `RevisionConflict`. Save a UUID before sending an operation. Retrying the identical command with it returns the first receipt for 24 hours, even if the revision changed. Reusing the UUID with different content raises `RequestConflict`. Supply the UUID explicitly for restart and sync.

Once an external service supplies a positive 64-bit generation, all subsequent upserts and removals require it, including recreation. A missing or lower generation raises `StaleGeneration`. Changing configuration at the same generation raises `GenerationConflict`. Advancing generation alone keeps the current connection and revision.

### Check placement before registration

```python
report = await client.subscriptions.validate(
    "east", subscription=events, connection=east
)
if report.ready:
    print("A compatible worker has capacity")
```

Read the flags in order. `published` checks the exact definition in the active build. `binding` checks for a matching, ready worker. `secret_version` checks the advertised credential version. `targets` checks action permissions for the plan. `available` (also `ready`) checks capacity, counting an existing slot for this instance as reusable. A later check requires the previous checks to pass on the same worker. Signal recipients are authorized again on delivery.

This snapshot neither reserves a slot nor opens a broker connection. It never fetches credentials. A starting worker can become available later. After upsert, use `wait_running` to confirm that the reader connected and applied the revision.

### Wait for a reader

Use the returned revision even when `changed` is false. A generation supplied by the caller can advance without changing the revision.

```python
api = client.subscriptions
change = await api.upsert("east", subscription=events, connection=east, generation=17)
status = await api.wait_running(change.id, revision=change.revision, timeout=30)
```

Pass a finite positive timeout in seconds. Each read checks authorization. A newer revision raises `RevisionConflict`, a paused reader raises `InvalidState`, and a terminal failure raises `ReaderFailed` with a safe `error_kind`. Missing, removed and inaccessible instances raise `NotFound`. Reconnecting readers can recover during the wait. A timeout raises `TimeoutError`. Cancellation and timeout leave the committed change intact. A successful wait describes the last observation. The broker may disconnect later.

### Reconcile a snapshot

Here `east` and `west` are authorized `RabbitMQ.Connection` objects. This additive sync preserves existing members absent from the input.

```python
from uuid import uuid4

from queuecumber.subscriptions import Instance

api = client.subscriptions
page = await api.list(subscription=events)
members = [Instance("east", east), Instance("west", west)]
request_id = uuid4()
result = await api.sync(
    subscription=events,
    instances=members,
    expected_set_revision=page.set_revision,
    request_id=request_id,
)
```

Use `remove_missing=True` only with a complete authoritative snapshot, a current set revision and permission for full-set deletion. An empty snapshot can remove the entire set. Remove externally versioned instances individually with a generation. A failed validation or write rolls back the whole request.

See [worker operations](../deployment/subscriptions.md) for credential policies, failure modes, ownership and upgrade instructions.
