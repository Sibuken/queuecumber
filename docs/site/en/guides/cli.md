# Investigate an order from the CLI

A customer has an order URL but no packing slip. Use the command line to locate the delay without starting a second shipment.

## 1. Find the run ID

Check the [order endpoint](../integrations/fastapi.md). If delivery is pending, use `queuecumber outbox status` on the relay host with access to the orders database. A growing `lag_seconds` suggests a delivery problem. For an accepted order, set `RUN_ID` to the returned ID.

## 2. Connect to the management API

Install the [worker binary](../deployment/host.md) for its CLI. Follow [access setup](../deployment/access.md) to start the management API and issue a key for `demo/cloud/shop`. The label tutorial leaves the API off.

Set `QUEUECUMBER_API` to the server origin, for example `http://127.0.0.1:8170`. Use HTTPS for a remote origin. Supply the same API key on standard input for each command.

```bash
queuecumber run get "$RUN_ID" --cluster demo --namespace cloud --tenant shop --token-stdin --json
queuecumber run history "$RUN_ID" --cluster demo --namespace cloud --tenant shop --token-stdin --json
```

## 3. Decide what to investigate

- No attempt yet? Ask an operator with namespace access to [inspect the queue](queues.md).
- Activity already started? Compare the recorded history with `run graph`. With log permission and an attempt ID, use `run logs` from the [CLI reference](../reference/cli.md).
- Operation in review? [Look for the external receipt](recovery.md). A missing log line does not establish that the call failed.

For a [drain](../deployment/shutdown.md) or [deployment change](deploy.md), use a separate authorized account. Record the observed generation, a reason and a unique operation key. If a response is lost, retry the same request with the same key.
