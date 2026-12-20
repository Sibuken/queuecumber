"""Private application channel of the Axum gateway. No network listener here."""

import hashlib
import hmac
import json
import secrets
import sys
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

from .problems import Problem, require
from .resources import resource
from .settings import cluster_dsn, identity_settings, management_settings

COOKIE = "__Host-qc_session"
API = yaml.safe_load(resource("contracts", "openapi.yaml"))
SETTINGS = management_settings()
TARGETS = SETTINGS.clusters
ORIGIN = SETTINGS.origin
PROXY = SETTINGS.proxy_secret.get_secret_value() if SETTINGS.proxy_secret else None
connections: dict[str, psycopg.Connection[dict[str, Any]]] = {}


def connect(dsn: str):
    c = connections.get(dsn)
    if c is None or c.closed:
        c = psycopg.Connection[dict[str, Any]].connect(
            dsn,
            autocommit=True,
            connect_timeout=2,
            application_name="qc-control",
            row_factory=dict_row,
            options="-c search_path=queuecumber,pg_catalog -c statement_timeout=3000 -c timezone=UTC",
        )
        connections[dsn] = c
    return c


def resolve(node):
    if "$ref" in node:
        path = node["$ref"].split("/")[1:]
        node = API
        for key in path:
            node = node[key]
    return node


def valid(schema, value):
    return Draft202012Validator(
        {"components": API["components"], **schema}, format_checker=FormatChecker()
    ).is_valid(value)


def match(req):
    parts = req["path"].split("/")
    for template, item in API["paths"].items():
        method = req["method"].lower()
        if not template.startswith("/api/") or method not in item:
            continue
        pattern = template.split("/")
        if len(pattern) != len(parts):
            continue
        if all(x.startswith("{") or x == v for x, v in zip(pattern, parts)):
            path = {x[1:-1]: v for x, v in zip(pattern, parts) if x.startswith("{")}
            spec = item[method]
            return path, spec, item.get("parameters", []) + spec.get("parameters", [])
    raise Problem(404, "NOT_FOUND")


def parameters(req, path, params):
    pairs = parse_qsl(
        req["query"], keep_blank_values=True, strict_parsing=True, max_num_fields=20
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


def body(req, spec):
    if "requestBody" not in spec:
        require(not req["body"], 400)
        return {}
    require(
        req["headers"].get("content-type", "").split(";")[0] == "application/json", 400
    )
    data = json.loads(req["body"])
    require(
        valid(
            resolve(spec["requestBody"])["content"]["application/json"]["schema"], data
        )
    )
    require("reason" not in data or data["reason"].strip())
    return data


def session(c, req, spec):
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
            len(PROXY) >= 32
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
                "delete from login_codes where digest=%s and expires_at>now() returning subject",
                (hashlib.sha256(data.get("token", "").encode()).digest(),),
            ).fetchone()
            require(row, 401, "INVALID_CODE")
            user = row["subject"]
        token = secrets.token_urlsafe(32)
        row = c.execute(
            "insert into sessions(digest,subject,csrf) values(%s,%s,%s) returning subject,csrf,expires_at",
            (hashlib.sha256(token.encode()).digest(), user, secrets.token_urlsafe(32)),
        ).fetchone()
        return dict(
            body=row,
            cookie=f"{COOKIE}={token}; Path=/; Secure; HttpOnly; SameSite=Lax",
            status=200,
        )
    cookie = SimpleCookie(headers.get("cookie", ""))
    require(COOKIE in cookie, 401, "UNAUTHENTICATED")
    digest = hashlib.sha256(cookie[COOKIE].value.encode()).digest()
    row = c.execute(
        "select subject,csrf,expires_at from sessions where digest=%s and expires_at>now()",
        (digest,),
    ).fetchone()
    require(row and (not PROXY or user == row["subject"]), 401, "UNAUTHENTICATED")
    if req["method"] != "GET":
        require(
            hmac.compare_digest(row["csrf"], headers.get("x-csrf-token", "")),
            403,
            "CSRF",
        )
    if op == "logout":
        c.execute("delete from sessions where digest=%s", (digest,))
        return dict(
            body=dict(revoked=True),
            status=200,
            cookie=f"{COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax",
        )
    if op == "sessionStatus":
        scopes = []
        for item in c.execute(
            "select cluster,namespace,tenant,permissions from grants where subject=%s order by cluster,namespace,tenant",
            (row["subject"],),
        ):
            if item["cluster"] in TARGETS:
                item["permissions"] = sorted(
                    set(item["permissions"]).intersection(
                        TARGETS[item["cluster"]].permissions
                    )
                )
                scopes.append(item)
        row["scopes"] = scopes
        return dict(status=200, body=row)
    return row["subject"]


def target(cluster):
    return connect(cluster_dsn(TARGETS[cluster].dsn_env).get_secret_value())


def sync(auth, cluster):
    return auth.execute(
        "insert into cluster_sync values(%s,now()) on conflict(cluster) do update set last_sync=excluded.last_sync returning last_sync",
        (cluster,),
    ).fetchone()


def clusters(auth, user):
    items = []
    for cluster, config in TARGETS.items():
        if (
            "clusters.read" not in config.permissions
            or not auth.execute(
                "select 1 from grants where subject=%s and cluster=%s and 'clusters.read'=any(permissions)",
                (user, cluster),
            ).fetchone()
        ):
            continue
        try:
            target(cluster).execute("select 1")
            item = dict(available=True, **sync(auth, cluster))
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
    return dict(status=200, body=dict(items=items))


def dispatch(req):
    from .operations import execute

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
            "select permissions,workflows from grants where subject=%s and cluster=%s and namespace=%s and tenant=%s",
            (user, cluster, ns, tenant),
        ).fetchone()
        if not grant:
            raise Problem(404, "NOT_FOUND")
        rights = set(grant["permissions"]).intersection(TARGETS[cluster].permissions)
        require(spec["x-permission"] in rights, 403, "FORBIDDEN")
        if "run_id" in path or op == "listReviews":
            require("runs.read" in rights, 403, "FORBIDDEN")
        data = body(req, spec)
        scope = dict(cluster=cluster, namespace=ns, tenant=tenant)
        try:
            conn = target(cluster)
            with conn.transaction():
                if req["method"] == "GET":
                    conn.execute("set transaction isolation level repeatable read")
                status, result = execute(
                    conn,
                    user,
                    scope,
                    op,
                    path,
                    q,
                    data,
                    req["headers"].get("idempotency-key"),
                    grant["workflows"],
                    rights,
                )
            if not op.startswith("watch"):
                return dict(status=status, body=result)
            snapshot = dict(items=result["items"])
            if op == "watchClusters":
                # Never let a slower replica overwrite a more recent read.
                sync_at = result["as_of"]
                auth.execute(
                    """insert into cluster_pages values(%s,%s,%s,%s,%s,%s)
                on conflict(subject,cluster,namespace,tenant) do update
                set items=excluded.items,last_sync=excluded.last_sync
                where cluster_pages.last_sync<excluded.last_sync and
                (cluster_pages.items<>excluded.items or cluster_pages.last_sync<now()-interval '5 seconds')""",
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
                """select last_sync,items from cluster_pages where subject=%s and cluster=%s
                and namespace=%s and tenant=%s""",
                (user, cluster, ns, tenant),
            ).fetchone()
            snapshot = dict(available=False, **(cached or {"items": []}))
        stream.append(
            dict(cluster_id=cluster, namespace=ns, tenant_id=tenant, **snapshot)
        )
    return dict(stream=stream)


def encode(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    raise TypeError()


def failure(status, code):
    return dict(
        status=status,
        body=dict(
            code=code,
            message=code,
            request_id=str(uuid4()),
            retryable=status in (429, 503),
        ),
    )


def main():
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
                    ("invalid", "missing", "cron")
                )
                else 409,
                code,
            )
        except psycopg.DataError:
            reply = failure(422, "INVALID_VALUE")
        except psycopg.errors.NoDataFound:
            reply = failure(404, "NOT_FOUND")
        except (psycopg.IntegrityError, psycopg.DatabaseError) as e:
            if isinstance(e, psycopg.OperationalError):
                reply = failure(503, "UNAVAILABLE")
            elif e.sqlstate == "QC409" or isinstance(e, psycopg.IntegrityError):
                reply = failure(409, "CONFLICT")
            else:
                print("database error", e.sqlstate, file=sys.stderr)
                reply = failure(500, "INTERNAL")
        except Exception as e:
            import traceback

            print(
                type(e).__name__,
                [(x.name, x.lineno) for x in traceback.extract_tb(e.__traceback__)],
                file=sys.stderr,
            )
            reply = failure(500, "INTERNAL")
        print(json.dumps(reply))


if __name__ == "__main__":
    main()
