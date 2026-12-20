# Management HTTP API

Use this API to build an operator view. For business transactions use the [Python client](client.md). The [OpenAPI contract](https://github.com/Sibuken/queuecumber/blob/master/contracts/openapi.yaml) lists request schemas, permissions and response codes for each operation.

## Open a session and read orders

Run the JavaScript on the HTTPS origin of a [configured authentication proxy](../deployment/access.md). The proxy supplies the authenticated subject. The browser handles the Secure, HttpOnly cookie `__Host-qc_session`. In local mode replace `{}` in the login body with `{token: code}` using a fresh one-time code.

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
    body: JSON.stringify({})
});
const scope = new URLSearchParams({namespace: "cloud", tenant_id: "shop"});
const runs = "clusters/demo/runs";
const page = await api(runs + "?" + scope + "&limit=10");
console.table(page.items.map(({run_id, state}) => ({run_id, state})));
```

A successful page has `items`, `as_of` and optionally `next_cursor`. To fetch the next page, send that token as `cursor` with the same filters. `limit` defaults to 50 and accepts 1–200. The default `view=roots` shows top-level starts. Use `view=children&parent_run_id=…` for a batch or `view=flat` for all runs. `GET /api/v1/session` returns the current session, CSRF token and scopes.

## Request cancellation

This function needs both `runs.read` and `runs.cancel`. The read-only account cannot run it. Obtain explicit confirmation and generate one key per operator action, for example with `crypto.randomUUID()`. Keep the key and request unchanged across retries.

```javascript
async function requestCancel(runId, reason, key) {
    return api(runs + "/" + encodeURIComponent(runId) + "/cancel?" + scope, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "X-CSRF-Token": session.csrf,
            "Idempotency-Key": key
        },
        body: JSON.stringify({reason})
    });
}
```

HTTP 202 returns a `receipt_id`. Read `GET /api/v1/clusters/demo/runs/{run_id}?namespace=cloud&tenant_id=shop` until the run closes. [Cancellation](../guides/cancellation.md) can leave work in progress. Sign out with `await api("session", {method: "DELETE", headers: {"X-CSRF-Token": session.csrf}})`.

| Response | What to check |
| --- | --- |
| 400 | Query parameters, request fields and key format |
| 401 | Expired session or consumed login code |
| 403 | Origin, proxy headers, CSRF and effective rights |
| 404 | Cluster, tenant, namespace and resource visibility |
| 409 | Read current state and check key reuse before retrying |
