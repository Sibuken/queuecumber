# Management HTTP API

Use this API to build an operator view. For business transactions use the [Python client](client.md). The [OpenAPI contract](https://github.com/Sibuken/queuecumber/blob/master/contracts/openapi.yaml) lists request schemas, permissions and response codes for each operation.

## Run the API separately from workers

The Rust binary serves the HTTP API and event streams. It checks the session and grants for every request and every stream refresh. A user who can list runs still needs separate permission to see inputs, results or logs.

The server reads workflow and signal schemas from the configured application. To run a monitoring replica without a Python interpreter, export the catalog in your application environment, then mount the JSON file read-only on the API host.

```bash
QUEUECUMBER_APP=examples.labels:app queuecumber catalog export > catalog.json
```

On the API host, configure [identity and cluster access](configuration.md) and run the binary.

```bash
QUEUECUMBER_CATALOG_FILE=/etc/queuecumber/catalog.json queuecumber ui
```

Regenerate the file and restart the API when registrations change. A monitoring replica should omit `runs.start` from its cluster permissions. For new manual starts, install the matching Python application and `queuecumber[postgres]` on the API host. The registered callback writes its business change in the same transaction as the start. Repeating an accepted request with the original key returns its receipt without invoking the callback again.

## Open a session and read orders

Run this on the [panel origin](../deployment/access.md). Read `apiKey` from the password field, clear the field and exchange the key once. The browser sends the `HttpOnly` cookie on subsequent requests. CLI and service clients can instead use `Authorization: Bearer <key>` on every request without cookies or CSRF tokens.

```javascript
async function api(path, options = {}) {
    const response = await fetch("/api/v1/" + path, {
        credentials: "same-origin", ...options
    });
    if (!response.ok) throw new Error(String(response.status));
    return response.json();
}

const session = await api("session", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({token: apiKey})
});
const scope = new URLSearchParams({namespace: "cloud", tenant_id: "shop"});
const runs = "clusters/demo/runs";
const page = await api(runs + "?" + scope + "&limit=10");
console.table(page.items.map(({run_id, state}) => ({run_id, state})));
```

A successful page has `items`, `as_of` and optionally `next_cursor`. To fetch the next page, send that token as `cursor` with the same filters. `limit` defaults to 50 and accepts 1–200. The default `view=roots` shows top-level starts. Use `view=children&parent_run_id=…` for a batch or `view=flat` for all runs. `GET /api/v1/session` returns the current session, CSRF token and scopes. Signed cursors expire after ten minutes and are bound to the key, route and filters.

## Search the catalog

Use `GET /api/v1/clusters/demo/workflows?namespace=cloud&tenant_id=shop&search=ship` to find accessible workflows such as `warehouse.shipment.v1`. The server matches a literal substring without regard to case before paginating. Omit `search` to list all permitted workflows. Check `manual_start` before offering a [manual launch](../guides/start.md).

## Request cancellation

This function needs both `runs.read` and `runs.cancel`. The read-only account cannot run it. Obtain explicit confirmation and generate one key per operator action, for example with `crypto.randomUUID()`. Keep the key and request unchanged across retries.

```javascript
async function requestCancel(runId, key) {
    return api(runs + "/" + encodeURIComponent(runId) + "/cancel?" + scope, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "X-CSRF-Token": session.csrf,
            "Idempotency-Key": key
        },
        body: JSON.stringify({})
    });
}
```

HTTP 202 returns a `receipt_id`. Read `GET /api/v1/clusters/demo/runs/{run_id}?namespace=cloud&tenant_id=shop` until the run closes. [Cancellation](../guides/cancellation.md) can leave work in progress. Sign out with `await api("session", {method: "DELETE", headers: {"X-CSRF-Token": session.csrf}})`.

| Response | What to check |
| --- | --- |
| 400 | Query parameters, request fields and key format |
| 401 | Invalid key or expired session |
| 403 | Origin, proxy headers, CSRF and effective rights |
| 404 | Cluster, tenant, namespace and resource visibility |
| 409 | Read current state and check key reuse before retrying |

## Read panel summaries

Use the prefix `/api/v1/clusters/{cluster_id}` and the `namespace` query parameter for all three GET requests.

| Path | Additional parameters | Permission and result |
| --- | --- | --- |
| `/attention` | `tenant_id` | `runs.read`. Counts stop at 100. Restricted categories are omitted. |
| `/capacity` | None | Both `workers.read` and `queues.read`. One snapshot per request, grouped by queue and pool. |
| `/schedule-preview` | `tenant_id`, `zone` and exactly one of `cron`, `interval_ms`, `at` | `schedules.write`. Returns nominal times without creating a schedule. |
