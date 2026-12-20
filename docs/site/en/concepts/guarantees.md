# Can an order run twice?

A single order can have one run, multiple attempts and more than one request to a shipping provider. Give each boundary its own identifier.

| Boundary | Identifier | What to keep stable |
| --- | --- | --- |
| HTTP request → workflow | `idempotency_key` | Namespace, tenant, workflow, key and payload during the retention window |
| Workflow → activity | `ctx.effect_id` | The provider's operation key across attempts of the same effect |
| Worker → history | Attempt and lease | Only the current owner can commit a result |
| Support request → order | Business ID | A unique order or receipt constraint across deliberate reruns |

## Test the failure boundary

Suppose a carrier creates a shipment and the worker crashes before saving the tracking number. A replacement can recover from history. It cannot infer whether the carrier accepted the request. Look up the original operation by its key before issuing another charge or shipment. A provider with no deduplication or lookup may require [manual review](../guides/recovery.md).

A client timeout leaves the run active. Reopen it by ID or [repeat the original start](../guides/start.md) within its key lifetime. A deliberate rerun creates another run. Protect the business operation even after request keys expire.

Use durable execution when waits, retries or recovery matter. For a calculation that can be discarded when its caller exits, a direct function call avoids the database round trips.
