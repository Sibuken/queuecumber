# SPDX-FileCopyrightText: Queuecumber contributors

"""Private application channel of the Axum gateway. No network listener here."""

import hashlib
import hmac
import json
import secrets
import sys
import traceback
from datetime import UTC, datetime
from http.cookies import SimpleCookie
from typing import Any
from urllib.parse import parse_qsl, urlsplit
from uuid import UUID, uuid4

import psycopg
import yaml
from jsonschema import Draft202012Validator, FormatChecker
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .operations import Request, execute
from .problems import Database, Problem, require, required
from .resources import resource
from .settings import cluster_dsn, identity_settings, management_settings

MIN_PROXY_SECRET_LENGTH = 32
COOKIE = "__Host-qc_session"
API = yaml.safe_load(resource("contracts", "openapi.yaml"))
SETTINGS = management_settings()
TARGETS = SETTINGS.clusters
ORIGIN = SETTINGS.origin
PROXY = SETTINGS.proxy_secret.get_secret_value() if SETTINGS.proxy_secret else None
connections: dict[str, psycopg.Connection[dict[str, Any]]] = {}


def connect(dsn: str) -> Database:
    """Reuse a live autocommit connection for a configured database."""
    c = connections.get(dsn)
    if c is None or c.closed:
        c = psycopg.Connection[dict[str, Any]].connect(
            dsn,
            autocommit=True,
            connect_timeout=2,
            application_name="qc-control",
            row_factory=dict_row,
            options=(
                "-c search_path=queuecumber,pg_catalog -c "
                "statement_timeout=3000 -c timezone=UTC"
            ),
        )
        connections[dsn] = c
    return c


def resolve(node: dict) -> dict:
    """Follow a local OpenAPI reference."""
    if "$ref" in node:
        path = node["$ref"].split("/")[1:]
        node = API
        for key in path:
            node = node[key]
    return node


def valid(schema: dict, value: object) -> bool:
    """Validate a value against the API schema and formats."""
    return Draft202012Validator(
        {"components": API["components"], **schema},
        format_checker=FormatChecker(),
    ).is_valid(value)


def match(req: dict) -> tuple[dict, dict, list[dict]]:
    """Find the operation and path variables for an incoming request."""
    parts = req["path"].split("/")
    for template, item in API["paths"].items():
        method = req["method"].lower()
        if not template.startswith("/api/") or method not in item:
            continue
        pattern = template.split("/")
        if len(pattern) != len(parts):
            continue
        if all(
            x.startswith("{") or x == v for x, v in zip(pattern, parts, strict=True)
        ):
            path = {
                x[1:-1]: v
                for x, v in zip(pattern, parts, strict=True)
                if x.startswith("{")
            }
            spec = item[method]
            return path, spec, item.get("parameters", []) + spec.get("parameters", [])
    raise Problem(404, "NOT_FOUND")


def parameters(req: dict, path: dict, params: list[dict]) -> dict:
    """Parse and validate query and path parameters."""
    pairs = parse_qsl(
        req["query"],
        keep_blank_values=True,
        strict_parsing=True,
        max_num_fields=20,
    )
    q = dict(pairs)
    require(len(pairs) == len(q), 400)
    allowed = set()
    for ref in params:
        p = resolve(ref)
        name = p["name"]
        if p["in"] == "query":
            allowed.add(name)
            values = q
        elif p["in"] == "path":
            values = path
        else:
            values = req["headers"]
            name = name.lower()
        if name not in values:
            require(not p.get("required"), 403 if name == "x-csrf-token" else 400)
            continue
        schema = p["schema"]
        if schema.get("type") == "integer":
            values[name] = int(values[name])
        if schema.get("type") == "boolean":
            require(values[name] in ("true", "false"), 400)
            values[name] = values[name] == "true"
        require(valid(schema, values[name]), 400)
        if resolve(schema).get("format") == "uuid":
            values[name] = str(UUID(values[name]))
    require(q.keys() <= allowed, 400)
    for k in ("since", "until"):
        if k in q:
            stamp = datetime.fromisoformat(q[k])
            require(stamp.tzinfo is not None, 400)
            q[k] = stamp.astimezone(UTC).isoformat()
    require("since" not in q or "until" not in q or q["since"] < q["until"], 400)
    return q


def body(req: dict, spec: dict) -> dict:
    """Decode a request body according to its operation schema."""
    if "requestBody" not in spec:
        require(not req["body"], 400)
        return {}
    require(
        req["headers"].get("content-type", "").split(";")[0] == "application/json",
        400,
    )
    data = json.loads(req["body"])
    require(
        valid(
            resolve(spec["requestBody"])["content"]["application/json"]["schema"],
            data,
        ),
    )
    require("reason" not in data or data["reason"].strip())
    return data


def session(c: Database, req: dict, spec: dict) -> dict | str:
    """Exchange login credentials or validate the current session."""
    headers = req["headers"]
    op = spec["operationId"]
    if req["method"] != "GET":
        require(headers.get("origin") == ORIGIN, 403, "ORIGIN")
    require(
        not any(
            k.startswith(("x-forwarded", "x-auth-", "x-remote-"))
            or k in ("authorization", "forwarded")
            for k in headers
        ),
        403,
        "UNTRUSTED_IDENTITY",
    )
    user = headers.get("x-qc-subject")
    if PROXY:
        require(
            len(PROXY) >= MIN_PROXY_SECRET_LENGTH
            and ORIGIN.startswith("https://")
            and user
            and hmac.compare_digest(PROXY, headers.get("x-qc-proxy", "")),
            403,
            "PROXY",
        )
    else:
        require(
            urlsplit(ORIGIN).hostname in ("localhost", "127.0.0.1")
            and "x-qc-subject" not in headers
            and "x-qc-proxy" not in headers,
            403,
            "LOCAL_ONLY",
        )
    if op == "login":
        data = body(req, spec)
        if PROXY:
            require(not data, 403)
        else:
            row = c.execute(
                "delete from login_codes where digest=%s and expires_at>now() "
                "returning subject",
                (hashlib.sha256(data.get("token", "").encode()).digest(),),
            ).fetchone()
            row = required(row, 401, "INVALID_CODE")
            user = row["subject"]
        token = secrets.token_urlsafe(32)
        row = c.execute(
            "insert into sessions(digest,subject,csrf) values(%s,%s,%s) "
            "returning subject,csrf,expires_at",
            (hashlib.sha256(token.encode()).digest(), user, secrets.token_urlsafe(32)),
        ).fetchone()
        return {
            "body": row,
            "cookie": f"{COOKIE}={token}; Path=/; Secure; HttpOnly; SameSite=Lax",
            "status": 200,
        }
    cookie = SimpleCookie(headers.get("cookie", ""))
    require(COOKIE in cookie, 401, "UNAUTHENTICATED")
    digest = hashlib.sha256(cookie[COOKIE].value.encode()).digest()
    row = c.execute(
        "select subject,csrf,expires_at from sessions where digest=%s and "
        "expires_at>now()",
        (digest,),
    ).fetchone()
    row = required(row, 401, "UNAUTHENTICATED")
    require(not PROXY or user == row["subject"], 401, "UNAUTHENTICATED")
    if req["method"] != "GET":
        require(
            hmac.compare_digest(row["csrf"], headers.get("x-csrf-token", "")),
            403,
            "CSRF",
        )
    if op == "logout":
        c.execute("delete from sessions where digest=%s", (digest,))
        return {
            "body": {"revoked": True},
            "status": 200,
            "cookie": f"{COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax",
        }
    if op == "sessionStatus":
        scopes = []
        for item in c.execute(
            "select cluster,namespace,tenant,permissions from grants where "
            "subject=%s order by cluster,namespace,tenant",
            (row["subject"],),
        ):
            if item["cluster"] in TARGETS:
                item["permissions"] = sorted(
                    set(item["permissions"]).intersection(
                        TARGETS[item["cluster"]].permissions,
                    ),
                )
                scopes.append(item)
        row["scopes"] = scopes
        return {"status": 200, "body": row}
    return row["subject"]


def target(cluster: str) -> Database:
    """Open the journal of a configured cluster."""
    return connect(cluster_dsn(TARGETS[cluster].dsn_env).get_secret_value())


def sync(auth: Database, cluster: str) -> dict | None:
    """Record the latest successful cluster synchronization."""
    return auth.execute(
        "insert into cluster_sync values(%s,now()) on conflict(cluster) do "
        "update set last_sync=excluded.last_sync returning last_sync",
        (cluster,),
    ).fetchone()


def clusters(auth: Database, user: str) -> dict:
    """List clusters visible to the authenticated subject."""
    items = []
    for cluster, config in TARGETS.items():
        if (
            "clusters.read" not in config.permissions
            or not auth.execute(
                "select 1 from grants where subject=%s and cluster=%s and "
                "'clusters.read'=any(permissions)",
                (user, cluster),
            ).fetchone()
        ):
            continue
        try:
            target(cluster).execute("select 1")
            item = dict(
                available=True,
                **required(sync(auth, cluster), 500, "SYNC_FAILED"),
            )
        except psycopg.Error:
            item = dict(
                available=False,
                **(
                    auth.execute(
                        "select last_sync from cluster_sync where cluster=%s",
                        (cluster,),
                    ).fetchone()
                    or {}
                ),
            )
        items.append(dict(cluster_id=cluster, **item))
    require(items, 403, "FORBIDDEN")
    return {"status": 200, "body": {"items": items}}


def _permissions(
    grant: dict,
    cluster: str,
    spec: dict,
    path: dict,
    op: str,
) -> set[str]:
    rights = set(grant["permissions"]).intersection(TARGETS[cluster].permissions)
    require(spec["x-permission"] in rights, 403, "FORBIDDEN")
    if "run_id" in path or op == "listReviews":
        require("runs.read" in rights, 403, "FORBIDDEN")
    return rights


def dispatch(req: dict) -> dict:
    """Authenticate and route a gateway request to the selected journals."""
    path, spec, params = match(req)
    op = spec["operationId"]
    q = parameters(req, path, params)
    auth = connect(identity_settings().dsn.get_secret_value())
    with auth.transaction():
        user = session(auth, req, spec)
    if isinstance(user, dict):
        return user
    if op == "listClusters":
        return clusters(auth, user)
    ns = q["namespace"]
    tenant = q.get("tenant_id", "")
    ids = q["clusters"].split(",") if op == "watchClusters" else [path["cluster_id"]]
    require(len(set(ids)) == len(ids), 400)
    stream = []
    for cluster in ids:
        require(cluster in TARGETS, 404, "NOT_FOUND")
        grant = auth.execute(
            "select permissions,workflows from grants where subject=%s and "
            "cluster=%s and namespace=%s and tenant=%s",
            (user, cluster, ns, tenant),
        ).fetchone()
        if not grant:
            raise Problem(404, "NOT_FOUND")
        rights = _permissions(grant, cluster, spec, path, op)
        data = body(req, spec)
        scope = {"cluster": cluster, "namespace": ns, "tenant": tenant}
        try:
            conn = target(cluster)
            with conn.transaction():
                if req["method"] == "GET":
                    conn.execute("set transaction isolation level repeatable read")
                request = Request(
                    user=user,
                    scope=scope,
                    op=op,
                    path=path,
                    query=q,
                    workflows=grant["workflows"],
                    rights=rights,
                )
                status, result = execute(
                    conn,
                    request,
                    data,
                    req["headers"].get("idempotency-key"),
                )
            if not op.startswith("watch"):
                return {"status": status, "body": result}
            snapshot = {"items": result["items"]}
            if op == "watchClusters":
                # Never let a slower replica overwrite a more recent read.
                sync_at = result["as_of"]
                auth.execute(
                    """
                        insert into cluster_pages values(%s,%s,%s,%s,%s,%s)
                        on conflict(subject,cluster,namespace,tenant) do update
                        set items=excluded.items,last_sync=excluded.last_sync
                        where cluster_pages.last_sync<excluded.last_sync and
                        (cluster_pages.items<>excluded.items
                    or cluster_pages.last_sync<now()-interval '5 seconds')
                        """,
                    (
                        user,
                        cluster,
                        ns,
                        tenant,
                        sync_at,
                        Jsonb(json.loads(json.dumps(result["items"], default=encode))),
                    ),
                )
                snapshot.update(available=True, last_sync=sync_at)
        except psycopg.OperationalError:
            if op != "watchClusters":
                raise
            cached = auth.execute(
                """
                    select last_sync,items from cluster_pages where
                        subject=%s and cluster=%s
                    and namespace=%s and tenant=%s
                    """,
                (user, cluster, ns, tenant),
            ).fetchone()
            snapshot = dict(available=False, **(cached or {"items": []}))
        stream.append(
            dict(cluster_id=cluster, namespace=ns, tenant_id=tenant, **snapshot),
        )
    return {"stream": stream}


def encode(value: object) -> str:
    """Convert timestamps and UUIDs to JSON strings."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    raise TypeError


def failure(status: int, code: str) -> dict:
    """Build an error response with a fresh request ID."""
    return {
        "status": status,
        "body": {
            "code": code,
            "message": code,
            "request_id": str(uuid4()),
            "retryable": status in (429, 503),
        },
    }


def _database_failure(e: psycopg.DatabaseError) -> dict:
    if isinstance(e, psycopg.OperationalError):
        reply = failure(503, "UNAVAILABLE")
    elif e.sqlstate == "QC409" or isinstance(e, psycopg.IntegrityError):
        reply = failure(409, "CONFLICT")
    else:
        print("database error", e.sqlstate, file=sys.stderr)
        reply = failure(500, "INTERNAL")
    return reply


def main() -> None:
    """Read gateway requests and emit one response per line."""
    for line in sys.stdin:
        try:
            reply = dispatch(json.loads(line))
            print(json.dumps(reply, default=encode, allow_nan=False))
            continue
        except Problem as e:
            reply = failure(e.status, e.code)
        except ValueError, RecursionError:
            reply = failure(400, "INVALID_FORMAT")
        except psycopg.errors.RaiseException as e:
            code = {
                "stale generation": "STALE_GENERATION",
                "no ready compatible capacity": "NO_CAPACITY",
                "signal conflict": "SIGNAL_CONFLICT",
            }.get(e.diag.message_primary or "", "CONFLICT")
            reply = failure(
                422
                if str(e.diag.message_primary).startswith(
                    ("invalid", "missing", "cron"),
                )
                else 409,
                code,
            )
        except psycopg.DataError:
            reply = failure(422, "INVALID_VALUE")
        except psycopg.errors.NoDataFound:
            reply = failure(404, "NOT_FOUND")
        except (psycopg.IntegrityError, psycopg.DatabaseError) as e:
            reply = _database_failure(e)
        # Isolate requests on the long-lived gateway channel.
        except Exception as e:  # noqa: BLE001
            print(
                type(e).__name__,
                [(x.name, x.lineno) for x in traceback.extract_tb(e.__traceback__)],
                file=sys.stderr,
            )
            reply = failure(500, "INTERNAL")
        print(json.dumps(reply))


if __name__ == "__main__":
    main()
