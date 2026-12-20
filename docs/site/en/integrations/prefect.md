# Move a carrier lookup from Prefect

Start with a read-only shipping quote. Keep the same input and receipt types so you can compare outputs before changing traffic. Open the [paired example](https://github.com/Sibuken/queuecumber/tree/master/examples/from_prefect) and run it from the repository root with uv, Python 3.14 and Docker Compose.

```bash
uv run --project examples --locked python -m examples.stack migrate
```

Expect `GROUND / BOX-17` twice. This checks the same business result under both implementations. It does not measure throughput.

| In Prefect | In Queuecumber |
| --- | --- |
| `job.py` defines the carrier request | Reuse the data types and provider function |
| Task in `before.py` | In `after.py` wrap the provider read in an idempotent activity |
| Flow that calls the task | An async workflow awaits the registered activity |
| Caller awaits a flow | Start with a stable request key, save the run ID and retrieve the result through its handle |

Move network calls and clock reads into activities. Review caching, retries and [schedules](../guides/scheduling.md) individually. The example transfers application logic. Existing histories and deployment settings stay in Prefect.

For cutover, compare read-only results first. Assign new orders to a single system. Stop the old schedule before enabling its replacement. Let existing runs finish under their original owner and keep their receipts. Roll back by routing only new orders back. [Reconcile writes](../guides/recovery.md) before reissuing any work.
