# Give an operator read access

A support engineer needs to check orders for `shop` in the `cloud` namespace of cluster `demo`. Give them a named API key. The gateway checks the configured permissions on each request.

## Install the browser panel

Download `queuecumber-panel-v0.6.1.tar.gz` from the [0.6.1 release](https://github.com/Sibuken/queuecumber/releases/tag/v0.6.1). Check the archive's SHA-256 against the digest shown on GitHub. Extract it to a new directory readable by the gateway process. The wheel provides the gateway and the archive provides the compiled panel.

```bash
mkdir panel-0.6.1
tar -xzf queuecumber-panel-v0.6.1.tar.gz -C panel-0.6.1
export QUEUECUMBER_UI_DIR="$PWD/panel-0.6.1"
```

Pass this variable to every gateway replica. The directory contains a `current` file and a subdirectory named after the manifest digest. After starting the gateway, compare `GET /ui-version` with the contents of `current`.

## Configure the gateway

Set `QUEUECUMBER_LISTEN_DSN` to a direct connection to a [migrated journal](../backend/migrations.md). Generate a random key in a secret manager, for example with `secrets.token_urlsafe(32)` in Python. Use a protected channel to share it with the engineer. For a local test, enter that key at the prompt. In production inject the JSON array directly into the gateway environment.

```bash
export QUEUECUMBER_CLUSTERS='{"demo":{"dsn_env":"QUEUECUMBER_LISTEN_DSN","permissions":["clusters.read","runs.read"]}}'
export QUEUECUMBER_API_KEYS="$(python -c '
import getpass, json
key = getpass.getpass("Support API key: ")
print(json.dumps([{
    "name": "support", "key": key, "role": "read",
    "scopes": [{"cluster": "demo", "namespace": "cloud", "tenant": "shop"}]
}]))')"
queuecumber ui
```

Each entry needs a unique name, a unique key of 32–512 printable ASCII characters without spaces, a role and at least one exact scope. The server rejects missing, empty or invalid configuration at startup.

| Role | Access within each scope |
| --- | --- |
| `read` | Cluster status, workflow catalog and run metadata, subject to `clusters.read`, `catalog.read` and `runs.read` |
| `operator` | Operations allowed by the cluster, including writes when enabled |

The cluster permissions cap both roles. Use an empty `tenant` only for namespace infrastructure. It never matches other tenants. To allow manual starts, give an operator `runs.start` on the cluster and add `"workflows":["cloud.prepare_snapshot.v1"]` to the key entry. The workflow list also limits catalog results and schedule creation. Leave it empty to expose no workflows.

## Sign in and verify access

Open the installed panel at `http://127.0.0.1:8170` and enter the key once. The browser sends a signed `Secure`, `HttpOnly` cookie for 30 minutes, including when it reconnects to the event stream. Reloading the page keeps the session. Sign out clears the cookie in that browser. A copied cookie can remain valid until expiry.

For [CLI requests](../guides/cli.md), supply the key on standard input with `--token-stdin` or inject `QUEUECUMBER_API_KEY` into the client. The CLI uses `Authorization: Bearer`. Check the returned scopes with `queuecumber auth status --token-stdin`. A read key must receive HTTP 403 for cancellation. Keep keys out of URLs, shell arguments, browser storage and logs.

## Rotate keys and run replicas

Set the same random `QUEUECUMBER_SESSION_SECRET` on every replica. Use the same length and character rules as for keys and a separate value. Without it each process generates a private signing secret at startup, so a restart invalidates its cookies and pagination cursors. Keep the key configuration and panel release directory consistent across replicas.

To revoke access, remove or replace the key in `QUEUECUMBER_API_KEYS` and restart every gateway. Retire old replicas before considering revocation complete. Rotating the signing secret invalidates all cookies and cursors. Already admitted commands can still finish.

Keep the listener on loopback. For network access, terminate TLS on a trusted reverse proxy and set `QUEUECUMBER_ORIGIN` to the exact HTTPS origin without a trailing slash. Preserve the client Authorization header and strip forwarding and identity headers. The gateway rejects proxy-supplied identities. The [Python client](../reference/client.md) connects directly and requires its own access controls.
