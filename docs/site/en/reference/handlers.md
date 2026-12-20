# Registration and execution contexts

`App(name)` creates a registry. Each decorator returns a `Handler`. Give the function one typed input and a return annotation. To receive a context, put it before the input. A synchronous workflow or wrong parameter count raises `TypeError`. Duplicate names and incompatible activity pools raise `ValueError`. Keep type names available at runtime for annotation resolution.

```python
from queuecumber import ActivityContext, App, WorkflowContext

app = App("cloud")
app.rate_policy("catalog", rate=5, burst=2)


@app.activity(name="catalog.read", idempotent=True)
async def read(ctx: ActivityContext, sku: str) -> str:
    async with ctx.rate_limit("catalog", key="main"):
        await ctx.heartbeat()
        return sku.upper()


@app.workflow(name="catalog.lookup", workflow_timeout=60)
async def lookup(ctx: WorkflowContext, sku: str) -> str:
    await ctx.sleep(seconds=1)
    return await read(sku)
```

## Decorator arguments

```text
app.workflow(fn=None, *, name=None, queue="default", version="1",
    priority="normal", fairness_key=None, concurrency_key=None,
    concurrency_limit=None, limit_name=None, lock_key=None,
    lock_mode="REJECT", signals=(), deduplication_key=None,
    queue_timeout=None, workflow_timeout=None)

app.activity(fn=None, *, name=None, queue="default", version="1",
    priority="normal", fairness_key=None, rate_policy=None,
    rate_key=None, pool=None, idempotent=False, retry=RetryPolicy(),
    reconcile=None, attempt_timeout=None, heartbeat_timeout=None)
```

- `name` defaults to the qualified function name. Use stable explicit names. `queue`, `version`, `priority` and `fairness_key` control [routing](../guides/admission.md). Selectors for fairness, concurrency, locks and rate limits take the input or a public field path.
- Pair `concurrency_key` with a positive integer `concurrency_limit`. Use `limit_name` to share a budget. A `lock_key` with `WAIT` queues conflicts. `REJECT` rejects a conflict. `deduplication_key` can [join open work](../guides/keys.md). `signals` declares accepted signal types.
- Set [timeouts](python.md) in seconds. `pool=None` selects `async_io` for async functions and `isolated` for sync functions. Use `blocking_io` for synchronous network clients. See [execution modes](../guides/pools.md).
- `app.rate_policy(name, *, rate, burst=1)` registers a positive rate and an integer burst. Use `rate_policy` with `rate_key` for [per-activity limits](../recipes/sync.md) or request individual permits as above. The first matching request can reuse the admission permit.
- `RetryPolicy(max_attempts=1, initial_delay_ms=500, multiplier=2, max_delay_ms=5000, jitter="none")` counts the first attempt. `jitter` accepts `none` or `full`. Invalid settings raise `ValueError`. Set `idempotent` only for repeatable operations. `reconcile` registers a provider check. See [error types](../guides/errors.md).

## WorkflowContext

| Call | Result |
| --- | --- |
| `await ctx.now()` | Recorded `datetime` reused during replay |
| `await ctx.sleep(seconds=5)` | Durable timer, returns `None` |
| `await ctx.wait_signal(schema, timeout=None)` | Typed [signal](../guides/coordination.md) or `TimeoutError` |
| `child = await ctx.spawn(lookup("a"))` | Starts a `ChildCall` and returns a `ChildHandle` with `run_id`. `await child.result()` returns the result or raises `WorkflowFailed`. |
| `await ctx.gather(*calls, concurrency=None)` | Ordered list of `Outcome` objects with `run_id`, `result` and `error`. Check `error` before reading the result. See [VMs](../recipes/vms.md). |
| `ctx.defer(handler, value, on_failure=OnFailure.STOP)` | Synchronously records a [compensation](../guides/saga.md). `OnFailure.CONTINUE` allows further cleanup after a failure. |
| `await ctx.compensate()` | Requests pending reversals in reverse order and returns `None` on success |

## ActivityContext

Log `run_id`, `step_id` and `attempt_id` for correlation. Use `effect_id` for the provider's idempotency key. `deadline` is expressed in Unix milliseconds. Check `cancel_requested` between interruptible operations. Report progress with `await ctx.heartbeat()` or `ctx.heartbeat_sync()`.

Use `async with ctx.rate_limit(policy, key=...)` or `with ctx.rate_limit_sync(policy, key=...)`. A missing permit channel or a synchronous permit request on the executor event loop raises `RuntimeError`.

`@app.lifespan(pool=...)` registers an async generator for one activity pool. `ctx.resources` holds `None`, a single resource or a tuple in registration order. For tests use `async with app.resources(pool) as resources`. See [Redis connection pools](../integrations/redis.md).

## Schedules, validation and testing

- `app.schedule(name, handler, value, tenant="default", **options)` registers a [schedule](../guides/scheduling.md) and returns `None`. `schedule_definition(name, handler, value, tenant=..., namespace="cloud", **options)` builds the dictionary. Choose one of `at`, `interval` and `cron`. Other options are `start`, `zone="UTC"`, `misfire="COALESCE"`, `catch_up=1` and `overlap="LATEST"`.
- `selector(lambda x: x.account)` returns `["account"]`. `route("default", "1", "normal", None)` returns an empty dictionary of overrides. Invalid paths or routes raise `ValueError`.
- `typed(schema, value, decode=False)` checks exact types and raises `TypeError` on mismatches. `decode=True` can rebuild dataclasses from dictionaries. `encode(value)` returns UTF-8 JSON bytes. `schema_id(t)` returns a [schema identifier](../guides/evolution.md).
- `await handler.invoke(ctx, value)` invokes the function directly. `deterministic(fn)` checks workflow restrictions. `await activate(handler, value, history, run_id)` returns a decision dictionary containing `command`, `waiting`, `success`, `failure` or `divergence`. Let the runtime handle `Suspend` and `Diverged`. See [unit tests](../guides/testing.md).
