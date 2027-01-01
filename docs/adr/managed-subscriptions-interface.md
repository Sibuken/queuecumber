# Managed subscriptions interface improvements

**Implemented locally · 2026-12-31.** See the [SDK reference](../site/en/reference/subscriptions.md) and [deployment guide](../site/en/deployment/subscriptions.md). These additions preserve the [existing delivery and trust boundaries](managed-subscriptions.md).

## What to keep

A service declares one versioned plan, registers instances at runtime, starts the recipient and lets a native reader deliver a typed signal. The [disk service](../../examples/managed_subscriptions/) and [VM provisioning service](../../examples/oslo/) use different provider schemas and the same model. A shipment service could use a carrier and tracking number in its address and a scan ID as its deduplication key.

Keep source identity independent of event data. Keep the first matching rule, lazy branches, strict signal schemas, one source prefix on the original event ID, and the same Rust evaluator for fixtures and live traffic. Keep authorization at the client and worker. A new endpoint still needs operator approval. Provider field names, supported versions and queue provisioning belong in the application.

## 1. Wait for a specific revision

**Priority 1 · SDK only.** Both examples implement a loop around `get`. Committing a registry change and establishing a consumer are independent events. A reader can still be serving an earlier configuration when a credential rotation commits.

```python
change = await client.subscriptions.upsert(
    source_id,
    subscription=events,
    connection=connection,
    generation=generation,
)
status = await client.subscriptions.wait_running(
    change.id,
    revision=change.revision,
    timeout=30,
)
```

Return the existing `SubscriptionStatus`. Require a positive finite timeout and an explicit revision. Read through the authorized `get` path. Check the revision before interpreting the state.

| Observation | Result |
| --- | --- |
| Enabled, `RUNNING` and both revision fields equal the requested revision | Return the snapshot. A later disconnect is still possible. |
| A newer revision is visible, including pause or restart | Raise `RevisionConflict`. A caller can explicitly choose to follow the new revision. |
| Missing, removed or access revoked | Propagate `NotFound` without disclosing which case occurred. |
| Paused at the requested revision | Raise `InvalidState`. |
| Terminal failure attributable to this revision | Raise a typed reader failure with a safe error category. Never include a connection string or event. |
| Waiting for an owner, connecting, reconnecting or still applying the change | Continue until the monotonic deadline. Raise `TimeoutError` on expiry. |

Keep `upsert` nonblocking with respect to the broker. Cancellation ends only the wait. Release the database connection between reads. Start with a short, bounded polling interval with jitter and cap each read by the remaining deadline. Avoid a task per source for fleet reconciliation. Use `list` for snapshots.

**Verification.** Use two competing clients, an unchanged upsert, an offline broker, a stale applied revision, a failed connection, removal and permission revocation. Check that a timeout leaves the mutation committed. Exercise cancellation with a pool of one and verify that a second request can acquire the connection. For large fleets measure reads per second before considering a notification channel.

## 2. Make invalid data distinct from an unrelated event

**Priority 1 · SDK helpers using the existing plan format.** A shipment update for another action should be ignored. A shipment update for the selected action with an incompatible schema must follow `on_invalid`. Putting both checks in `when` silently routes the second case through `on_unmatched`.

```python
# Expanded form
fields = require(if_else(compatible, fields, None))
scan = require(if_else(raw_scan.is_string() & (raw_scan != ""), raw_scan, None))

# SDK helpers
fields = require(fields, check=compatible)
scan = required_text(raw_scan)
```

Use `when` for selection. Use the checked value in the selected rule's projection. A false check raises the existing `Required` error, a nonboolean check is invalid and a skipped branch stays unevaluated. Keep `require(value)` unchanged. `required_text` accepts a nonempty string, preserving case and whitespace. It performs no coercion, trimming or ID generation. Apply a shared version check to the complete projected object once.

**Verification.** Compare exported plans against the expanded expressions. Cover missing, null, empty, zero, false, a number, a valid string and malformed nested JSON on an unselected branch. Verify the three distinct outcomes with native fixtures, then check ACK, rejection into a configured DLQ and a single committed signal on a broker. A failed projection must never fall through to a second rule.

## 3. Explain errors and expression cost offline

**Priority 2 · diagnostics first.** The current `events.test` result is suitable for assertions. Its failure path can look like `rules[0].when.args[0].args[0]…`. A developer often needs to know which check failed, whether the rule matched and which limit was reached.

Use the opt-in `events.explain(...)` and a corresponding CLI mode. Use the same native evaluation and keep `test` results stable. Return the rule index, stage (predicate, target, ID or projection), code, original plan path, static node count and actual per-delivery visits, parsed byte count and budget spent. Distinguish invalid input from an invalid plan. Report only bounded identifiers and counters. Omit field values, bodies, headers, metadata, endpoints, secrets and excerpts from parser errors.

### Evidence from two applications

These are static counts in compact exported JSON. An occurrence in the tree does not imply execution on every event.

| Definition | Rules | Expression nodes | `parse_json` occurrences | Plan bytes |
| --- | ---: | ---: | ---: | ---: |
| Disk readiness | 1 | 74 | 8 | 3,143 |
| VM creation, earlier draft with repeated validation | 2 | 1,072 | 48 | 35,702 |
| VM creation, one version check on the projection | 2 | 552 | 25 | 18,945 |

A Python variable referring to an expression expands at every use. The original VM plan hit `LimitExceeded` with an extra 128 KiB string inside a wrapped payload. The revised plan passes [the same fixture check](../../examples/oslo/checks.py) in all four formats. The wrapped versioned sample still hits the evaluation limit at 256 KiB of extra data. These are sample points for these exact plans. The 1 MiB body limit alone cannot predict evaluation cost.

The offline observer reports zero nested parses for both direct VM samples. A wrapped legacy notification previously ran 12 nested parses and a wrapped versioned one ran 16. Both now execute one parse. The versioned sample uses its result 15 more times. The evaluator still charges 26,140 bytes for the fixture or 5,401,832 bytes with an extra 128 KiB string. The 256 KiB variant fails during projection. The wrapped disk sample reuses one result five times.

Reproduce the current static counts from the repository root with `examples/.venv/bin/python`.

```python
from examples.managed_subscriptions import events as disks
from examples.oslo import events as vms
from queuecumber.codec import encode

for definition in (disks, vms):
    plan = encode(definition.export())
    print(
        definition.name,
        plan.count(b'"op":'),
        plan.count(b'"op":"parse_json"'),
        len(plan),
    )
```

**Verification.** Compare the reported outcome with `events.test` on both fixture sets. Test one and several rules with direct and wrapped notifications, including a large unused field. Confirm an unselected invalid branch performs zero parses. Check that injected secret markers never appear and diagnostics add no work to live deliveries when disabled.

## 4. Share a decoded value within one delivery

The compiler compares full serialized `parse_json` subtrees and chooses one most frequently repeated expression per plan. Only a successful evaluation of that expression on the active branch creates a stored value. The delivery context holds the decoded JSON and its logical byte and visit costs. It releases the original bytes. Rust borrows the selected fields until it has to materialize the leaf. The compiled plan holds no message state.

Reuse charges the original v1 costs. If either budget may be exhausted, the ordinary evaluator produces the exact error at the current expression path. The delivery context is discarded after each call. Caching by the raw string increased peak allocation on large bodies. Keeping every intermediate result would multiply the memory bound by the number of expressions.

**Local measurements.** The table shows medians of nine alternating pairs in one optimized ARM64 process. Each invocation projects an already decoded input through a compiled plan. The baseline includes the diagnostic interface and predates reuse and field selection. Peak values are live bytes requested from the Rust allocator above the pre-call baseline in a separate run. These figures exclude the worker process, AMQP, journal, plan compilation and initial JSON decode.

| Synthetic input | Previous µs | Revised µs | Previous peak bytes | Revised peak bytes |
| --- | ---: | ---: | ---: | ---: |
| Disk, direct | 2.702 | 1.477 | 2,123 | 1,462 |
| Disk, wrapped | 4.378 | 2.058 | 2,191 | 2,191 |
| VM, legacy | 16.463 | 5.653 | 4,211 | 1,753 |
| VM, legacy wrapped | 28.965 | 5.351 | 4,211 | 3,439 |
| VM, versioned | 29.066 | 8.736 | 5,655 | 1,753 |
| VM, versioned wrapped | 50.087 | 7.379 | 5,655 | 4,157 |
| Wrapped versioned with 128 KiB extra | 1,872.931 | 421.655 | 267,811 | 265,224 |
| Malformed nested JSON | 0.592 | 0.605 | 803 | 803 |
| Simple direct filter miss | 0.190 | 0.183 | 645 | 645 |
| Simple direct match | 0.888 | 0.899 | 1,453 | 1,453 |

The small controls moved in both directions. The largest observed absolute regression here was 0.013 µs on malformed JSON. A differential check of 10,452 generated inputs found identical complete results, including rejection codes and paths. Keep the end-to-end subscription load report separate.

## 5. Match trusted connection settings directly

Use `connection.authorization_target(source_id)` to precompute the allowed targets for `subscriptions.connection`. The helper and the SDK use one normalization path. Callers with an existing JSON-based policy can keep it. A trusted service still checks scope, identity, action and definition. Inline credentials identify a version and mode only. A deployment that must restrict the account should allow specific secret references. Test crossed IDs, endpoints and credential references, case normalization, versions and redaction.

Continue to show provider decoding, deduplication, rotation and removal in examples. Provider event semantics belong in application code. The broker operator owns the topology.

## Adoption and rollback

Both priority 1 changes are additive. Existing plans, workers and database schemas can stay in service. Offline diagnostics require the matching native binary. Rollback uses the explicit `get` loop and expanded v1 expressions. If a change alters the serialized plan, publish a new definition version. To disable reuse, compile with no selected expression. This preserves logical limits and results.
