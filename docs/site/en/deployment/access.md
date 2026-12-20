# Give an operator read access

A support engineer needs to check orders for `shop` in the `cloud` namespace of cluster `demo`. Give them run metadata first. Inputs, results, logs and control commands have separate permissions.

## Connect the management process

Supply two PostgreSQL connection strings from your secret store. `QC_AUTH` holds identities, sessions and grants. `QC_DEMO` points to the target journal. They can point to the same migrated database for a local exercise. A separate identity database needs the [journal migrations](../backend/migrations.md) too. Keep owner credentials with the migrator.

```bash
export QUEUECUMBER_CLUSTERS='{"demo":{"dsn_env":"QC_DEMO","permissions":["clusters.read","runs.read"]}}'
queuecumber ui
```

In the identity database, create a grant for the verified subject.

```sql
INSERT INTO queuecumber.grants
    (subject, cluster, namespace, tenant, permissions, workflows)
VALUES ('support', 'demo', 'cloud', 'shop',
        ARRAY['clusters.read','runs.read'], ARRAY[]::text[]);
```

Effective permissions are the intersection of cluster configuration and the matching grant. An empty tenant applies to operations without a tenant. It is never a wildcard. The `workflows` list constrains manual starts. For data isolation use separate tenant scopes. Check the effective permissions with `GET /api/v1/session`.

## Sign in locally

Keep the local service on loopback. Run this helper in a trusted process with access to the identity database. Deliver its return value once to the operator through a protected channel. The default lifetime is one minute. Do not write the code to logs.

```python
import os
import secrets

import psycopg


def issue_support_code() -> str:
    token = secrets.token_urlsafe(32)
    with psycopg.connect(os.environ["QC_AUTH"]) as conn:
        conn.execute(
            "INSERT INTO queuecumber.login_codes(digest,subject) "
            "VALUES (sha256(convert_to(%s,'UTF8')), %s)",
            (token, "support"),
        )
    return token
```

Use the code with the [CLI](../reference/cli.md) or the [session API](../reference/http.md). Confirm that listing runs works, reading an input is denied and a different tenant is inaccessible. Revoke the grant by deleting that exact row. Sign out and check that the old session no longer works.

## Serve users behind an authentication proxy

1. Set `QUEUECUMBER_ORIGIN` to the exact public HTTPS origin and `QUEUECUMBER_PROXY_SECRET` to a random secret of at least 32 characters. Restrict direct access to the service. See the [OWASP REST security guidance](https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html).
2. Authenticate before forwarding. Strip inbound `X-QC-Subject` and `X-QC-Proxy`. Set them on every upstream request using the verified subject and shared secret. Remove `Authorization`, `Forwarded`, `X-Forwarded*`, `X-Auth-*` and `X-Remote-*`. Preserve the browser's `Origin`.
3. Test a read-only account before granting writes. Endpoints with a run ID also require `runs.read`. Give worker and deployment operations their own grants.

Management grants apply to the HTTP API. The [Python client](../reference/client.md) needs its own caller checks. Workers execute trusted code for their queues. Keep credentials out of workflow payloads, which can enter durable history.
