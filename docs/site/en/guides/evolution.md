# Change inputs and workflows while orders are open

A supplier adds a warehouse code to each order. Existing orders can still be waiting for approval. Preserve their original input type and handler names, then introduce the new contract alongside them.

## Choose a payload

```python
from dataclasses import dataclass

from queuecumber import App, encode, schema_id, typed


@dataclass(frozen=True)
class OrderV1:
    number: str
    units: int


@dataclass(frozen=True)
class OrderV2:
    number: str
    units: int
    warehouse: str


app = App("cloud")


@app.workflow(name="orders.count.v1")
async def count_old(order: OrderV1) -> int:
    return order.units


@app.workflow(name="orders.count.v2", version="2")
async def count_new(order: OrderV2) -> int:
    return order.units


sample = typed(OrderV2, {"number": "A", "units": 2, "warehouse": "east"}, decode=True)
assert schema_id(OrderV1) != schema_id(OrderV2)
assert len(encode(sample)) < 4 * 1024 * 1024
```

- Prefer concrete JSON scalars, `list[T]` and typed dataclasses. Field types are checked exactly. `True` cannot stand in for the integer `1`. Nested dataclasses and lists are checked recursively.
- Convert UUIDs, timestamps and decimals to an agreed string format at the boundary. Keep byte streams in storage and pass an immutable object reference and checksum. Avoid arbitrary unions and generic dictionaries in handler signatures.
- `Client.start_request` rejects encoded input above 4 MiB. This check covers the initial input. Leave room for history and transport overhead. `encode` produces compact, sorted UTF-8 JSON and rejects non-finite floats.

## Protect replay during rollout

1. Keep the old class in its original module. `schema_id` includes module and qualified name, plus field annotations for dataclasses. A move or added field can change registration even with a default value.
2. Register both handlers. The catalog checks definitions by name. Changing `version=` alone under the same name can cause `registration conflict`. Keep the old activity registrations too.
3. Replay sanitized histories from before and after each wait with the [replay test](testing.md). Inserting an activity before a recorded timer changes the command at that position even if all types match.
4. [Deploy a compatible build](deploy.md) with both versions. Switch new orders and schedules to v2. Route retries of old requests to the original version and key. Keep a rollback image able to serve all open runs.
5. Before retiring v1, check outstanding starts in the outbox, schedules, open children and clients that still fetch v1 results. For `NON_DETERMINISTIC`, save the divergent sequence number and expected and actual decisions. Reproduce the mismatch offline. Restoring compatible code alone does not guarantee a stopped run resumes.
