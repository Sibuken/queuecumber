# Wait for a VM in two OpenStack installations

A provisioning service knows the VM UUID and project in advance. It starts a workflow before an event can arrive. Nova reports that the VM is active. The native Queuecumber reader routes the notification to that workflow, which checks the installation, VM and project before returning the state.

Try this with two local RabbitMQ brokers. The VM UUID and Oslo message ID are identical on both. The projects are different.

## Run it

Use Python 3.14 or 3.15, uv and Docker Compose v2. From the repository root, run

```sh
uv sync --project examples --locked
examples/.venv/bin/python -m examples.stack oslo
```

The first sync builds the native worker from the checkout. If an existing editable environment still has an older binary, run `uv sync --project examples --locked --reinstall-package queuecumber`. No OpenStack account, client library or external broker is required.

The command creates a temporary PostgreSQL journal, two brokers and a private directory for secret files. Only loopback ports are published. It runs one ordinary workflow worker and a separate `worker start --subscriptions-only` process. The local publisher uses RabbitMQ's management API. The Rust process owns the AMQP connections, filtering, projection, delivery and acknowledgements. The demo removes its workers, files, containers and volumes on exit.

Expected application output, apart from Compose progress

```text
east running, repeated registration kept revision 1
west running, repeated registration kept revision 1
east VM active, west VM active
Duplicate acknowledged, unrelated event ignored, one signal per VM
Malformed envelope reached the dead-letter queue
west VM active while east reconnects
east VM active with secret version 2
east detached, queue preserved, west consumer unchanged
```

[Follow the sequence in demo.py](demo.py). It adds west after east reaches `RUNNING`. Repeating an identical registration preserves the revision and the broker channel. The publisher then sends the same east bytes again **after** the first workflow has completed. This models a duplicate publication. The check waits for the broker's ACK counter to advance and reads the journal to confirm one consumed signal and receipt per run. It also checks that a malformed envelope reaches the dead-letter queue.

During rotation the demo changes the real east account password, writes a new secret file and temporarily stops the east RabbitMQ application. This keeps east in `RECONNECTING` while a second west VM completes. It restarts east, verifies a new creation through the rotated credentials and removes the east subscription. The queue stays in place. The original west channel stays open.

## Read the two rules

Start with [the workflow and plan](./__init__.py). There is one definition, `nova-create@1`, for the queue `qc.vm-created`. Transport and notification schema are independent.

1. With `messaging`, the body is already a notification. With `messagingv2`, the literal keys `body["oslo.version"]` and `body["oslo.message"]` must both exist. Version `"2.0"` selects lazy JSON parsing of the inner string. A damaged envelope is invalid.
2. Select the rule by the **inner** `event_type`. For versioned events the rule requires `payload["nova_object.version"]` to match `1.x`. The guard runs inside the selected projection so an incompatible version reaches the DLQ.
3. Build the workflow address `vm/{source.id}/{instance_id}` and pass the inner `message_id` as `signal_id`. Queuecumber qualifies the ID once, for example `["east","evt-91"]`. The application uses a separate stable start key ending in `/create`.

| Nova event | Read fields from | VM | Project | State |
| --- | --- | --- | --- | --- |
| `compute.instance.create.end` | `payload` | `instance_id` | `tenant_id` | `state` |
| `instance.create.end` | `payload["nova_object.data"]` | `uuid` | `tenant_id` | `state` |

Only `InstanceCreated(installation_id, instance_id, project_id, state)` reaches the workflow. The trusted subscription ID supplies `installation_id`. The Queuecumber namespace and tenant come from the client and worker policy. Nova's `tenant_id` is a project to check inside the workflow. Extra notification fields stay out of the signal.

A valid unrelated event is acknowledged locally. Missing IDs, invalid required fields and unsupported versions use `on_invalid="reject"`. Configure a dead-letter route before enabling a reader. A rejected message can otherwise be lost.

**One creation per VM address.** An event never starts a workflow. Start the recipient before the notification can arrive. If Nova assigns the UUID only after submission, account for that ordering in your integration. This example has no operation ID in the notification. A delayed, previously unseen event could reach a later run reusing the same address. Keep the installation ID stable across credential changes. For repeated operations include a provider correlation ID in the address or carry a trustworthy original `expected_run_id`. An accepted retry is deduplicated only while its [receipt is retained](../../docs/site/en/reference/client.md).

## When Nova creates the VM before the application knows it

The runnable example expects a waiting workflow. To accept direct creations instead, use a build with journal V18 and register a workflow named `vm.reconcile` with `InstanceCreated` as its input. Publish a new definition version. Inside `route`, replace the final signal rule with the following action, keeping the envelope, version and field checks above it.

```python
events.when(kind == event_type).start(
    reconcile_vm,
    event_id=required_text(event["message_id"]),
    input=fields,
)
```

Authorize `subscriptions.start` for `vm.reconcile` and include it in the binding's `start_targets`. The first match wins. Appending this rule below an identical signal predicate cannot handle a missing recipient. Use one notification stream per installation. Two Nova formats can carry different IDs for one creation.

Have an activity read Nova in the trusted installation and verify the actual VM and project. Check the application's command record. If it identifies an existing operation, signal that operation with its confirmed run ID and a stable signal ID. Otherwise import the verified VM under a unique installation and VM key. Never send another create request to Nova. Separate events and activity retries can race. The [disk example](../managed_subscriptions/README.md) demonstrates the database constraint that keeps one resource row.

## Check a sample without Docker

```sh
examples/.venv/bin/python -m examples.oslo.checks
```

[The offline checks](checks.py) pass [synthetic JSON fixtures](fixtures/) through `events.test` using the installed Rust engine. They verify the exact address, signal key and payload for all four transport/schema combinations, including a third source. They also cover missing fields, unrelated notifications, invalid nested JSON and incompatible versions.

For a redacted breakdown run the following command. The direct samples execute zero nested JSON parses. Both wrapped fixtures execute a single nested parse. The legacy fixture reuses the result 11 times and the versioned fixture 15 times. The result is discarded after each delivery.

```sh
examples/.venv/bin/python - <<'PYTHON'
import json
from examples.oslo import events
from examples.oslo.fixtures import sample

for name in ("legacy", "legacy-v2", "versioned", "versioned-v2", "unknown-major"):
    report = events.explain(body=json.loads(sample(name)), source_id="east")
    print(name, report["stage"], report["json_parses"], report["json_reuses"], report["charged_bytes"])
PYTHON
```

The checks also add an unused 128 KiB field to each format. Test representative payload sizes before enabling a real queue. A reused Python expression expands at every use in the plan. The logical cost of repeated decoding and copying counts toward the evaluation budget even on a cache hit. With this plan, a 256 KiB extra field inside the wrapped versioned fixture triggers `LimitExceeded` and follows the invalid-message policy.

The versioned fixtures follow [Nova Bobcat](https://docs.openstack.org/nova/2023.2/reference/notifications.html) (`InstanceCreatePayload` 1.12) and [Nova Hibiscus](https://docs.openstack.org/nova/2026.2/reference/notifications.html) (1.13). The legacy mapping follows [Nova 34.0.0](https://github.com/openstack/nova/blob/34.0.0/nova/notifications/base.py), checked against [34.1.0](https://github.com/openstack/nova/blob/34.1.0/nova/notifications/base.py) in [the 2026.2 release series](https://releases.openstack.org/hibiscus/). We added synthetic [Oslo notification fields](https://github.com/openstack/oslo.messaging/blob/master/oslo_messaging/notify/notifier.py), including `message_id`, and the [2.0 envelope](https://github.com/openstack/oslo.messaging/blob/master/oslo_messaging/_drivers/common.py). The tests exercise those formats on local brokers and fixtures. They do not certify other releases or a live OpenStack deployment.

## Measure one busy queue

A missing recipient can delay a valid VM event queued behind it. The optional [single-queue benchmark](hot_queue.py) uses the same local setup with only east subscribed and keeps the native prefetch at one. Use a new CSV path or omit `--csv` to print only the summary.

```sh
examples/.venv/bin/python -m examples.oslo.hot_queue --csv oslo-queue.csv
```

For each of two `wait_ms` settings the benchmark alternates an unrelated first event and a matching event with no workflow. A valid notification follows immediately. It times the second publish through the journal receipt for 50 pairs of each kind, then sends 16 valid notifications in a burst behind a missing recipient. Each valid event must complete its own workflow. The reader rejects missing recipients to the DLQ and stays on the same channel.

In the [local measurements](../../docs/site/en/guides/subscription-load.md) the median delay behind a missing recipient was 3.27 ms at zero wait and 1,013.57 ms with a one-second wait. Start the workflow before issuing the Nova request when possible. Keep the wait short and isolate streams that can tolerate different delays. With zero wait, configure a replay path from the DLQ.

## Connect another installation

Keep the demo local. In your own service, import the definitions from [the application module](./__init__.py) and adapt the following steps to a trusted deployment.

1. Check Nova's [notification settings](https://docs.openstack.org/nova/2026.2/configuration/config.html) and the [Oslo driver](https://docs.openstack.org/oslo.messaging/latest/reference/notifier.html). Identify the notification transport's broker and virtual host, which may differ from RPC. Confirm the effective topic exchange (`control_exchange` commonly defaults to `nova`), any transport overrides and the actual topics on the broker.
2. Choose one stream per installation. The local east binding is `nova-east` / `nova` / `versioned_notifications.info`. West uses `nova-west` / `nova` / `notifications.info`. Check `[notifications] versioned_notifications_topics`, `[oslo_messaging_notifications] topics` and the priority suffix. With `notification_format=both`, binding both streams can deliver two representations of one operation with different message IDs.
3. Ask the broker operator to provision a dedicated durable queue named `qc.vm-created` in each vhost, bind it to the selected exchange and routing key, and configure a DLX and DLQ. The dedicated binding gives the service its own copy. Sharing an OpenStack consumer's queue would divide deliveries between applications. Grant a dedicated account permission to check and consume this queue. See [the local topology](brokers.py) and [RabbitMQ permissions](https://www.rabbitmq.com/docs/4.2/access-control).
4. Publish the workflow and subscription catalog, then give eligible workers a read-only [binding policy](../../docs/site/en/deployment/subscriptions.md). Mount the trusted CA and a secret file containing `username` and `password`. Use a DNS name covered by the server certificate. The following worker policy permits a third site.

```json
{
  "bindings": [{
    "namespace": "cloud",
    "tenant": "operations",
    "name": "nova-create",
    "id": "north",
    "targets": ["nova.wait-for-create"],
    "endpoint": {
      "host": "rabbit.north.example.org",
      "port": 5671,
      "virtual_host": "nova-north",
      "tls_profile": "default"
    },
    "tls_roots": "/run/trust/rabbit-ca.pem",
    "secret_id": "nova/north",
    "versions": {"17": "/run/secrets/north-17.json"}
  }]
}
```

With a pre-authorized endpoint, adding a source requires one configuration request at runtime. There is no third rule. New endpoints outside the worker policy require an operator to deploy that permission first. The client must use the same scope and a positive authorization callback. Restrict its actions. As in `authorize_sites`, build an allowlist with `connection.authorization_target(source_id)` from trusted settings. This checks the endpoint and credential together.

```python
from examples.oslo import events
from queuecumber import Client
from queuecumber.subscriptions import RabbitMQ, SecretRef


async def register_north(client: Client) -> int:
    result = await client.subscriptions.upsert(
        "north",
        subscription=events,
        connection=RabbitMQ.Connection(
            host="rabbit.north.example.org",
            virtual_host="nova-north",
            credentials=SecretRef("nova/north", version="17"),
        ),
        generation=17,
    )
    await client.subscriptions.wait_running(
        "north", revision=result.revision, timeout=30
    )
    return result.revision
```

The wait checks both `RUNNING` and the matching `applied_revision`. A timeout leaves the committed registration in place. For rotation provision the new broker credential, mount its versioned file, authorize the path and upsert with a higher generation. Revoke obsolete credentials once the replacement is serving. Plain AMQP and the temporary broker interruption in the demo are local test settings.
