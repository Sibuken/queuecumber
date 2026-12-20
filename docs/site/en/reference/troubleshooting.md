# Troubleshooting

Capture the run ID, build, queue and last committed event before restarting anything. If there is no run ID yet, start with the request key and order ID.

| Symptom | First check | Next action |
| --- | --- | --- |
| Local SDK returns a command | Did you call `activate` once? | Start a [durable worker](../tutorial/first-workflow.md) |
| Missing SQLAlchemy, psycopg or Alembic | Check which Python environment runs the client or CLI | Install the [PostgreSQL extra](../backend/client.md) |
| `unsupported schema` or incomplete journal | Check the journal database and the worker protocol separately from the Alembic revision | [Verify the migration](../backend/migrations.md) |
| `Outbox command failed` | Check role grants, the application DSN and whether it points at a journal | [Check the outbox schema](../backend/outbox.md) |
| `registration conflict` | Compare the existing handler definition with the new catalog | Keep compatible registrations and give incompatible handlers distinct names. [Test replay](../guides/testing.md). |
| `invalid pool capacity` or `slot limit` | Check pools actually present in the catalog and counts | [Size the worker](../deployment/scaling.md) |
| `/readyz` returns 503 | Database, import path, resource startup, drain status | [Inspect the session](../guides/inspect.md) |
| Healthy worker, no starts | Check active build and route | [Diagnose the queue](../guides/queues.md) |
| Accepted order has no run ID in the API | Check outbox delivery and the exact request key | [Inspect relay lag](../backend/outbox.md) |
| `Python loop heartbeat timeout` | Compare logs with CPU pressure and blocking calls | [Check the loop metric](../guides/monitoring.md) |
| Connections exhausted | Count per-process pools, overflow and overlapping builds | [Budget connections](../deployment/scaling.md) |
| Schedule was missed | Inspect pause state, zone, pending and skipped counts | [Review both policies](../guides/schedule-policies.md) |
| `NON_DETERMINISTIC` | Compare the first divergent decision with recorded history | Restore a [compatible build](../guides/deploy.md) |
| `NEEDS_REVIEW` | Find the provider receipt by effect key | [Reconcile before retrying](../guides/recovery.md) |
| Worker stays in `DRAINING` | Inspect active attempts and provider timeout | [Check the shutdown budget](../deployment/shutdown.md) |

Keep secrets and customer payloads out of incident reports. Include the relevant IDs and the observed transition instead.
