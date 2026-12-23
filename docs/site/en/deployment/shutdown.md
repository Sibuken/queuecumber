# Stop a worker gracefully

For planned maintenance, allow the worker to finish its accepted attempts. A workflow waiting on a durable timer can continue on another compatible worker. You do not need to keep a process alive until the entire workflow finishes.

## Drain one session

1. Check that a replacement is ready and eligible for the same queue. Prevent automatic replacement of the retiring instance.
2. Read the current generation and session IDs using the [deployment queries](../guides/deploy.md). Set `SESSION_ID` and `GENERATION`. With `workers.drain` permission, issue the following command and provide an API key on standard input.

```bash
queuecumber worker drain "$SESSION_ID" --expected-generation "$GENERATION" \
  --cluster demo --namespace cloud --token-stdin \
  --idempotency-key "drain-$SESSION_ID" --json
```

3. Look for `DRAINING` in the logs. The worker stops accepting attempts, drops readiness and continues renewing active leases. Executor lifespan hooks release resources on normal exit.
4. Wait for `DRAINED` in the logs or `queuecumber.worker_sessions.mode` before removing the instance. A [build switch](../guides/deploy.md) initiates this automatically for old sessions.

In **Infrastructure → Workers**, match the **worker session id** to the session you asked to drain. Here the first worker can accept work. The second shows `DRAINING`, **ready** is `false` and **draining** is `1`. Wait for that last attempt to finish and confirm `DRAINED` before stopping the worker. Open **Drained** to find completed sessions. **Current** includes both serving and draining sessions.

![Two workers on the same queue, one serving and one draining a single attempt](../../assets/panel/workers.png)

## Leave room for SIGTERM

| Setting | Default or example | Effect |
| --- | --- | --- |
| `QUEUECUMBER_DRAIN_WARN_MS` | 300000 ms | Logs a slow drain without interrupting an activity |
| `QUEUECUMBER_TERMINATION_MS` | 50000 ms | Worker shutdown budget after SIGTERM |
| `TimeoutStopSec`, `stop_grace_period` or `terminationGracePeriodSeconds` | 60 seconds in the examples | Outer limit before the platform can force termination |

A SIGTERM starts the termination budget even if the worker is already draining. For long activities, initiate a planned drain before stopping the service. Check active attempts and provider calls if you see `drain warning`. If the budget expires, look for `termination budget exhausted`. A replacement can recover eligible work after lease expiry. [Check external effects](../guides/recovery.md) before retrying uncertain writes.

## Rehearse

In staging, submit an order and start the drain during a slow activity. Watch readiness change, confirm no new attempts land on the retiring session, then reopen the run by ID. Verify a single packing slip and a completed drain.
