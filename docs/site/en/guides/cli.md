# Investigate an order from the CLI

A customer has an order URL but no packing slip. Use the command line to locate the delay without starting a second shipment.

## 1. Find the run ID

Check the [order endpoint](../integrations/fastapi.md). If delivery is pending, use `queuecumber outbox status` on the relay host with access to the orders database. A growing `lag_seconds` suggests a delivery problem. For an accepted order, set `RUN_ID` to the returned ID.

## 2. Connect to the management API

Install the [worker binary](../deployment/host.md). The same executable supplies the CLI. Local migration, outbox and worker commands use environment variables. Remote inspection needs a management API, a configured cluster and a login code. The label tutorial leaves the management API off.

For a local management process, configure `QC_AUTH`, `QUEUECUMBER_APP` and the journal connection. A database administrator must grant the operator access to `demo/cloud/shop`. The cluster permission list limits what user grants can authorize. Start a read-only example in its own terminal.

```bash
export QUEUECUMBER_CLUSTERS='{"demo":{"dsn_env":"QUEUECUMBER_LISTEN_DSN","permissions":["clusters.read","runs.read"]}}'
queuecumber ui
```

In the client terminal set `QUEUECUMBER_API` to the origin, for example `http://127.0.0.1:8170`. Use HTTPS for a remote origin. Run each command separately and supply a fresh one-time code on standard input.

```bash
queuecumber run get "$RUN_ID" --cluster demo --namespace cloud --tenant shop --token-stdin --json
queuecumber run history "$RUN_ID" --cluster demo --namespace cloud --tenant shop --token-stdin --json
```

## 3. Decide what to investigate

- No attempt yet? Ask an operator with namespace access to [inspect the queue](queues.md).
- Activity already started? Compare the recorded history with `run graph`. With log permission and an attempt ID, use `run logs` from the [CLI reference](../reference/cli.md).
- Operation in review? [Look for the external receipt](recovery.md). A missing log line does not establish that the call failed.

For a [drain](../deployment/shutdown.md) or [deployment change](deploy.md), use a separate authorized account. Record the observed generation, a reason and a unique operation key. If a response is lost, retry the same request with the same key.
