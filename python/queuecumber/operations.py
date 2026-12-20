# SPDX-FileCopyrightText: Queuecumber contributors

"""Scoped projections and transactional command receipts for the v1 API."""

import hashlib
import json
import re
from dataclasses import MISSING, dataclass, fields, is_dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, get_args, get_origin, get_type_hints
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from . import schema_id, typed
from .problems import Database, Problem, require, required
from .registry import get_app
from .settings import management_settings

if TYPE_CHECKING:
    from types import GenericAlias

    from .workflow import Handler


def schema(t: type | GenericAlias) -> dict[str, Any]:
    """Describe a handler input for the management API."""
    if is_dataclass(t):
        return {
            "type": "object",
            "properties": {k: schema(v) for k, v in get_type_hints(t).items()},
            "additionalProperties": False,
            "required": [
                f.name
                for f in fields(t)
                if f.default is MISSING and f.default_factory is MISSING
            ],
        }
    if get_origin(t) is list:
        return {"type": "array", "items": schema(get_args(t)[0])}
    if not isinstance(t, type):
        raise KeyError(t)
    return {
        "type": {
            int: "integer",
            float: "number",
            str: "string",
            bool: "boolean",
            type(None): "null",
            dict: "object",
        }[t],
    }


def validate(t: type, value: object) -> object:
    """Decode a submitted value or reject the request."""
    try:
        return typed(t, value, decode=True)
    except (KeyError, ValueError, TypeError) as err:
        raise Problem(422, "SCHEMA") from err


def mask(value: object) -> object:
    """Redact sensitive fields recursively before returning a payload."""
    if isinstance(value, dict):
        return {
            k: "***"
            if re.search(
                "secret|password|token|key|credential|authorization",
                k,
                re.IGNORECASE,
            )
            else mask(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [mask(v) for v in value]
    return value


def clean(item: dict) -> dict:
    """Omit absent fields from a response record."""
    return {k: v for k, v in item.items() if v is not None}


@dataclass(frozen=True, kw_only=True)
class Request:
    """Bind the authorized user, scope and permissions to one API request."""

    user: str
    scope: dict
    op: str
    path: dict
    query: dict
    workflows: list[str]
    rights: set[str]


def _catalog(c: Database, request: Request) -> list[dict]:
    workflows, rights = request.workflows, request.rights
    rows = []
    for item in c.execute(
        "select name,registration_id from catalog where name=any(%s) and "
        "definition->>'kind'='workflow' order by name",
        (workflows,),
    ):
        h = get_app().handlers.get(item["name"])
        if h and h.registration == item["registration_id"]:
            rows.append(
                {
                    "workflow": h.name,
                    "version": h.definition["version"],
                    "manual_start": h.name in get_app().manual_starts
                    and "runs.start" in rights,
                    "input_schema": schema(h.input),
                    "signals": {schema_id(t): schema(t) for t in h.signals},
                },
            )
    return rows


def _run_page(
    c: Database,
    request: Request,
    run: str | None,
    pos: list | None,
    limit: int,
) -> list[dict]:
    scope, q = request.scope, request.query
    ns, tenant = scope["namespace"], scope["tenant"]
    view = q.get("view", "roots")
    parent = q.get("parent_run_id")
    require((view == "children") == bool(parent), 400)
    if parent:
        require(
            c.execute(
                "select 1 from runs where run_id=%s and namespace=%s and tenant=%s",
                (parent, ns, tenant),
            ).fetchone(),
            404,
            "NOT_FOUND",
        )
    stamp, last = pos or ["infinity", "ffffffff-ffff-ffff-ffff-ffffffffffff"]
    rows = c.execute(
        """
            select * from run_cards where namespace=%s and tenant_id=%s
            and (%s::text='flat' or parent_run_id is not distinct from
                %s::uuid)
            and workflow=coalesce(%s,workflow) and state=coalesce(%s,state)
            and run_id=coalesce(%s::uuid,run_id) and has_errors=coalesce(%s,
                has_errors)
            and created_at>=coalesce(%s::timestamptz,'-infinity') and
                created_at<coalesce(%s::timestamptz,'infinity')
            and (created_at,run_id)<(%s,%s) order by created_at desc,
                run_id desc limit %s
            """,
        (
            ns,
            tenant,
            "flat" if run else view,
            parent,
            q.get("workflow"),
            q.get("state"),
            run,
            q.get("has_errors"),
            q.get("since"),
            q.get("until"),
            stamp,
            last,
            limit + 1,
        ),
    ).fetchall()
    for row in rows:
        row["cluster_id"] = scope["cluster"]
    return rows


def _add_links(rows: list[dict], rights: set[str]) -> None:
    for node in rows:
        for interval in node["intervals"]:
            for field, key, permission in (
                ("trace", "trace_id", "traces.read"),
                ("logs", "attempt_id", "logs.read"),
            ):
                settings = management_settings()
                template = settings.trace_url if field == "trace" else settings.logs_url
                ident = interval.get(key, "")
                if (
                    permission in rights
                    and re.fullmatch("[0-9a-f-]{32,36}", ident)
                    and "{id}" in template
                ):
                    url = template.replace("{id}", ident)
                    if urlsplit(url).scheme == "https" and urlsplit(url).hostname:
                        interval[field + "_url"] = url


def page(c: Database, request: Request, run: str | None) -> dict:
    """Read a scoped page and bind its continuation to the caller."""
    scope, user, op, path, q = (
        request.scope,
        request.user,
        request.op,
        request.path,
        request.query,
    )
    limit = q.get("limit", 50)
    binding = Jsonb(
        [scope, user, op, path, {k: v for k, v in q.items() if k != "cursor"}],
    )
    pos = None
    if "cursor" in q:
        row = c.execute(
            "select position from page_tokens where token=%s and scope=%s and "
            "expires_at>now()",
            (UUID(q["cursor"]), binding),
        ).fetchone()
        row = required(row, 400, "CURSOR")
        pos = row["position"]
    now = datetime.now(UTC)
    extra: dict[str, Any] = {}
    next_pos = None
    name = "items"
    offset = pos or 0
    if op == "listWorkflows":
        rows = _catalog(c, request)[offset:]
    elif op in ("listRuns", "watchEvents", "watchClusters"):
        rows = _run_page(c, request, run, pos, limit)
        extra["as_of"] = now
        if len(rows) > limit:
            next_pos = [
                rows[limit - 1]["created_at"].isoformat(),
                str(rows[limit - 1]["run_id"]),
            ]
    else:
        extra["revision"] = required(
            c.execute(
                "select revision from runs where run_id=%s",
                (run,),
            ).fetchone(),
        )["revision"]
        if op == "getHistory":
            rows = c.execute(
                """
                    select seq,data->>'event' kind,at occurred_at,
                        nullif(data->>'step_id','') step_id,attempt_id,
                    data->>'effect_id' effect_id,
                        data->>'child_run_id' child_run_id from history where
                        run_id=%s and seq>%s order by seq limit %s
                    """,
                (run, offset, limit + 1),
            ).fetchall()
            if rows:
                next_pos = rows[min(limit, len(rows)) - 1]["seq"]
        elif op == "getGraph":
            extra["as_of"] = now
            name = "nodes"
            rows = c.execute(
                """
                    select step_id,label,predecessors,child_run_id,intervals from
                        execution_graph where run_id=%s
                    and ((%s::timestamptz is null and %s::timestamptz is null)
                        or exists(select 1 from jsonb_array_elements(intervals) i
                    where (i->>'start_at')::timestamptz<coalesce(%s::timestamptz,
                        'infinity') and
                    coalesce((i->>'end_at')::timestamptz,now())
                        >coalesce(%s::timestamptz,'-infinity')))
                    order by step_id limit %s offset %s
                    """,
                (
                    run,
                    q.get("since"),
                    q.get("until"),
                    q.get("until"),
                    q.get("since"),
                    limit + 1,
                    offset,
                ),
            ).fetchall()
            _add_links(rows, request.rights)
        else:
            item = c.execute(
                """
                    select l.* from attempts a left join
                        log_buffers l on l.attempt_id=a.attempt_id and
                        (a.ended_at is null or a.ended_at>now()-(select logs from
                        retention)) and (expires_at is null or expires_at>now())
                    where a.run_id=%s and a.attempt_id=%s
                    """,
                (run, path["attempt_id"]),
            ).fetchone()
            item = required(item, 404, "NOT_FOUND")
            extra = clean(
                {
                    "incomplete": item["incomplete"]
                    if item["entries"] is not None
                    else True,
                    "last_batch_at": item["last_batch_at"],
                },
            )
            rows = (item["entries"] or [])[offset:]
    if len(rows) > limit and not op.startswith("watch"):
        c.execute("delete from page_tokens where expires_at<=now()")
        extra["next_cursor"] = str(
            required(
                c.execute(
                    "insert into page_tokens(scope,position) values(%s,%s) "
                    "returning token",
                    (binding, Jsonb(next_pos or offset + limit)),
                ).fetchone(),
            )["token"],
        )
    return {name: [clean(r) for r in rows[:limit]], **extra}


def execute(
    c: Database,
    request: Request,
    b: dict,
    key: str | None,
) -> tuple[int, dict]:
    """Dispatch an authorized operation in the current transaction."""
    scope, op, path, q = request.scope, request.op, request.path, request.query
    ns, tenant = scope["namespace"], scope["tenant"]
    run = path.get("run_id", q.get("run_id"))
    row = {}
    if run:
        row = c.execute(
            "select workflow,revision,status from runs where run_id=%s and "
            "namespace=%s and tenant=%s",
            (run, ns, tenant),
        ).fetchone()
        row = required(row, 404, "NOT_FOUND")
    if not tenant:
        require(ns == "cloud", 404, "NOT_FOUND")
    if b:
        return command(c, request, b, key)
    if op in (
        "listWorkflows",
        "listRuns",
        "getHistory",
        "getGraph",
        "getAttemptLogs",
        "watchEvents",
        "watchClusters",
    ):
        return 200, page(c, request, run)
    if op == "getRun" and row["status"] in (
        "SUCCEEDED",
        "FAILED",
        "TIMED_OUT",
        "CANCELLED",
    ):
        require(
            c.execute(
                "select 1 from history where run_id=%s limit 1",
                (run,),
            ).fetchone(),
            410,
            "HISTORY_REMOVED",
        )
    if op == "getRun":
        card = c.execute("select * from run_cards where run_id=%s", (run,)).fetchone()
        return 200, dict(cluster_id=scope["cluster"], **clean(required(card)))
    if op in ("getInput", "getResult"):
        item = c.execute(
            "select input,result from runs where run_id=%s",
            (run,),
        ).fetchone()
        return 200, {
            "value": mask(required(item)["input" if op == "getInput" else "result"]),
        }
    return _projection(c, request)


def _projection(c: Database, request: Request) -> tuple[int, dict]:
    scope, op, path = request.scope, request.op, request.path
    ns, tenant = scope["namespace"], scope["tenant"]
    if op == "listWorkers":
        rows = c.execute("""
            select id worker_session_id,mode state,slots,queue,draining_at,
                mode='DRAINING' and draining_at<now()
                -interval '5 minutes' overdue,build build_id,active and
                expires_at>now() active,
            (select count(*) from attempts where session_id=u.id and
                state='RUNNING') draining,ready and expires_at>now() ready from
                worker_sessions u
            """)
    elif op == "getDeployment":
        item = c.execute(
            'select worker_group "group",build build_id,generation from '
            "deployments where namespace=%s and worker_group=%s",
            (ns, path["group"]),
        ).fetchone()
        item = required(item, 404, "NOT_FOUND")
        return 200, item
    elif op == "listQueues":
        rows = c.execute(
            """
                with pending as (
                select w.queue, w.pool, w.reason, greatest(q.due_at, q.retry_at)
                    as due
                from waiting_commands w join commands q using(command_id)
                where q.namespace = %s
                )
                select queue, pool, reason, count(*) as depth,
                coalesce(floor(extract(epoch from statement_timestamp() -
                min(due) filter (where isfinite(due) and
                    due <= statement_timestamp()))), 0)::bigint as age_seconds,
                min(due) filter (where isfinite(due) and
                    due > statement_timestamp()) as next_due_at
                from pending group by queue, pool, reason
                order by age_seconds desc, depth desc, queue, pool, reason
                """,
            (ns,),
        )
    elif op == "listLimits":
        rows = c.execute(
            "select name,capacity,count(run_id) used from quotas left join "
            "reservations using(namespace,name,key) where namespace=%s group "
            "by name,key,capacity",
            (ns,),
        )
    elif op == "listReviews":
        rows = c.execute(
            "select run_id,revision,attempt_id,effect_id,step_id from "
            "open_reviews where namespace=%s and tenant=%s",
            (ns, tenant),
        )
    elif op == "listAudit":
        rows = c.execute(
            "select command_id,subject,target,action,at,outcome,reason from "
            "management_audit where cluster=%s and namespace=%s and tenant=%s "
            "order by at desc",
            (scope["cluster"], ns, tenant),
        )
    elif op == "listNotifications":
        rows = c.execute(
            "select event_id,kind,total,state,attempts from outbox where "
            "namespace=%s and tenant=%s order by created_at desc",
            (ns, tenant),
        )
    elif op in ("listSchedules", "getSchedule"):
        rows = c.execute(
            """
                select name id,owner,version,paused,skipped,next_at,merged,
                    definition->>'zone' zone,definition->>'workflow' workflow,
                    definition->>'cron' cron,
                    definition->'interval_ms' interval_ms from schedules
                where definition->>'namespace'=%s and
                    definition->>'tenant'=%s and name=coalesce(%s,name)
                """,
            (ns, tenant, path.get("id")),
        )
        if op == "getSchedule":
            item = rows.fetchone()
            item = required(item, 404, "NOT_FOUND")
            return 200, clean(item)
    else:
        raise Problem(404, "NOT_FOUND")
    return 200, {"items": [clean(v) for v in rows]}


def registered(c: Database, name: str) -> Handler:
    """Require matching local and journal registrations."""
    h = get_app().handlers.get(name)
    if h is None:
        raise Problem(422, "UNREGISTERED")
    require(
        c.execute(
            "select 1 from catalog where name=%s and registration_id=%s",
            (name, h.registration),
        ).fetchone(),
        422,
        "UNREGISTERED",
    )
    return h


def decide(c: Database, run: str | None, b: dict, receipt: str, user: str) -> None:
    """Record the operator decision for an unresolved effect."""
    r = c.execute(
        "select status,revision from runs where run_id=%s for update",
        (run,),
    ).fetchone()
    r = required(r)
    require(
        r["status"] == "NEEDS_REVIEW" and r["revision"] == b["expected_revision"],
        409,
        "STALE_REVISION",
    )
    item = c.execute(
        "select handler from open_reviews where run_id=%s and step_id=%s and "
        "attempt_id=%s and effect_id=%s",
        (run, b["step_id"], b["attempt_id"], b["effect_id"]),
    ).fetchone()
    item = required(item, 409, "CASE_MISMATCH")
    if b["decision"] == "confirm_success":
        validate(registered(c, item["handler"]).output, b["result"])
        outcome = {"success": b["result"]}
    else:
        require(b["error_code"].strip())
        outcome = {"failure": b["error_code"]}
    c.execute(
        "insert into audit(decision,run_id,step_id,actor,reason,request) "
        "values(%s,%s,%s,%s,%s,%s)",
        (receipt, run, b["step_id"], user, b["reason"], Jsonb(b)),
    )
    event = {
        "event": "Resolved",
        "step_id": b["step_id"],
        "effect_id": b["effect_id"],
        "decision": receipt,
        "outcome": b["decision"],
    }
    c.execute("select emit(%s,%s,%s)", (run, Jsonb(event), b["attempt_id"]))
    c.execute(
        "select activity_result(%s,%s,%s,null)",
        (run, b["step_id"], Jsonb(outcome)),
    )


@dataclass
class _Action:
    c: Database
    request: Request
    body: dict
    target: str | None
    receipt: str

    def apply(self, operation: str, **fields: object) -> object:
        c = self.c
        ns, tenant = self.request.scope["namespace"], self.request.scope["tenant"]
        return required(
            c.execute(
                "select apply(%s,%s) value",
                (operation, Jsonb(dict(namespace=ns, tenant=tenant, **fields))),
            ).fetchone(),
        )["value"]

    def start(self, h: Handler | None, value: object) -> tuple[int, dict]:
        c, b, user, receipt = self.c, self.body, self.request.user, self.receipt
        if h is None:
            raise Problem(422, "UNREGISTERED")
        require(h.name in get_app().manual_starts, 422, "MANUAL_START_DISABLED")
        run = str(uuid4())
        opts = {}
        if h.deduplication_key:
            opts["dedup"] = h.deduplication_key(value)
        actual = self.apply(
            "start",
            run=run,
            workflow=h.name,
            registration=h.registration,
            input=b["input"],
            key=receipt,
            **opts,
        )
        if actual == run:
            get_app().manual_starts[h.name](c, run, user, value)
        status = 201 if actual == run else 200
        result = {
            "run_id": actual,
            "outcome": "created" if actual == run else "joined",
            "history_available": True,
        }
        return status, result

    def signal(self, run: str | None) -> dict | None:
        c, scope, b = self.c, self.request.scope, self.body
        workflow = required(
            c.execute(
                "select workflow from runs where run_id=%s for update",
                (run,),
            ).fetchone(),
        )["workflow"]
        old = c.execute(
            "select response from receipts where scope=%s and key=%s",
            (Jsonb([scope, "signal", run]), b["signal_id"]),
        ).fetchone()
        if not old:
            signal = next(
                (
                    t
                    for t in registered(c, workflow).signals
                    if schema_id(t) == b["signal_type"]
                ),
                None,
            )
            signal = required(signal, 422, "INVALID_REQUEST")
            validate(signal, b["payload"])
        self.apply(
            "signal",
            run=run,
            id=b["signal_id"],
            schema=b["signal_type"],
            value=b["payload"],
        )
        return old

    def infrastructure(self) -> tuple[int, dict]:
        op, ns = self.request.op, self.request.scope["namespace"]
        c, b, target, receipt = self.c, self.body, self.target, self.receipt
        activation = op == "activateBuild"
        params = (
            {"group": target, "build": b["build_id"], "key": receipt}
            if activation
            else {"session": target}
        )
        params["generation"] = b["expected_generation"]
        if not activation:
            group = c.execute(
                "select generation from deployments where namespace=%s and "
                "worker_group='cloud' for update",
                (ns,),
            ).fetchone()
            require(
                group and group["generation"] == params["generation"],
                409,
                "STALE_GENERATION",
            )
        v = required(
            c.execute(
                "select runtime(%s,%s) value",
                ("activate" if activation else "drain", Jsonb(params)),
            ).fetchone(),
        )["value"]
        if activation:
            status = 200
            result = {"group": target, "build_id": b["build_id"], "generation": v}
            return status, result
        return 202, {"receipt_id": receipt, "state": v}

    def schedule(self, h: Handler | None) -> None:
        op, c, b, target = self.request.op, self.c, self.body, self.target
        ns, tenant = self.request.scope["namespace"], self.request.scope["tenant"]
        c.execute("select pg_advisory_xact_lock(hashtextextended(%s,5))", (target,))
        current = c.execute(
            "select version,owner from schedules where name=%s and "
            "definition->>'namespace'=%s and definition->>'tenant'=%s for "
            "update",
            (target, ns, tenant),
        ).fetchone()
        require(current or op == "applySchedule", 404, "NOT_FOUND")
        require(
            b["expected_version"] == (current["version"] if current else 0),
            409,
            "STALE_VERSION",
        )
        if op == "applySchedule":
            if h is None:
                raise Problem(422, "UNREGISTERED")
            require(not current or current["owner"] == "api", 409, "CODE_OWNED")
            d = {
                k: b[k]
                for k in (
                    "input",
                    "workflow",
                    "zone",
                    "misfire",
                    "overlap",
                    "catch_up",
                    "cron",
                    "interval_ms",
                )
                if k in b
            }
            d.update(
                name=target,
                namespace=ns,
                tenant=tenant,
                registration=h.registration,
                start=b.get("at"),
            )
            self.apply("schedule", name=target, definition=d)
        else:
            self.apply("pause_schedule", name=target, paused=op == "pauseSchedule")

    def perform(self) -> tuple[int, dict, bool]:
        c, user, op, b, receipt = (
            self.c,
            self.request.user,
            self.request.op,
            self.body,
            self.receipt,
        )
        run = self.request.path.get("run_id")
        old = None
        h = None
        value = None
        status = 202
        result: dict[str, object] = {"receipt_id": receipt}
        if op in ("startWorkflow", "applySchedule"):
            h = registered(c, b["workflow"])
            require(h.kind == "workflow" and h.definition["version"] == b["version"])
            value = validate(h.input, b["input"])
        if op == "startWorkflow":
            status, result = self.start(h, value)
        elif op == "resolveReview":
            decide(c, run, b, receipt, user)
        elif op == "cancelRun":
            require(self.apply("cancel", run=run), 409, "CLOSED")
        elif op == "rerun":
            result["run_id"] = self.apply(
                "rerun",
                run=run,
                reason=b["reason"],
                key=receipt,
                failed_only=b["failed_only"],
            )
        elif op == "sendSignal":
            old = self.signal(run)
            if old:
                result = old["response"]
        elif op in ("activateBuild", "drainWorker"):
            status, result = self.infrastructure()
        elif op in ("applySchedule", "pauseSchedule", "resumeSchedule"):
            self.schedule(h)
        else:
            raise Problem(404, "NOT_FOUND")
        return status, result, bool(old)


def command(
    c: Database,
    request: Request,
    b: dict,
    key: str | None,
) -> tuple[int, dict]:
    """Apply a management action and persist its idempotent receipt."""
    user, scope, op, path, workflows = (
        request.user,
        request.scope,
        request.op,
        request.path,
        request.workflows,
    )
    require(key and key.strip() and b["reason"].strip())
    run = path.get("run_id")
    target = (
        run
        or path.get("worker_session_id")
        or path.get("group")
        or path.get("id")
        or b.get("id")
        or b.get("workflow")
    )
    binding = Jsonb([scope, op, target])
    ns, tenant = scope["namespace"], scope["tenant"]
    if op in ("startWorkflow", "applySchedule"):
        require(b["workflow"] in workflows, 422, "UNREGISTERED")
    c.execute(
        "select "
        "pg_advisory_xact_lock(hashtextextended(jsonb_build_array(%s::jsonb,"
        "%s::text)::text,7))",
        (binding, key),
    )
    fingerprint = hashlib.sha256(
        json.dumps(b, sort_keys=True, allow_nan=False).encode(),
    ).digest()
    prior = c.execute(
        "select * from receipts where scope=%s and key=%s",
        (binding, key),
    ).fetchone()
    if prior:
        require(prior["fingerprint"] == fingerprint, 409, "IDEMPOTENCY_CONFLICT")
        if op == "startWorkflow":
            result = prior["response"]
            available = bool(
                c.execute(
                    "select 1 from history where run_id=%s limit 1",
                    (result["run_id"],),
                ).fetchone(),
            )
            return 200, dict(result, outcome="reused", history_available=available)
        return prior["status"], prior["response"]

    receipt = str(uuid4())
    action = _Action(c, request, b, target, receipt)
    status, result, old = action.perform()
    if op == "sendSignal" and old:
        receipt = result["receipt_id"]
    else:
        c.execute(
            """
                insert into management_audit(command_id,cluster,namespace,tenant,
                    target,action,subject,reason,outcome)
                values(%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
            (
                receipt,
                scope["cluster"],
                ns,
                tenant,
                target,
                op,
                user,
                b["reason"],
                result.get("outcome", "accepted"),
            ),
        )

    def save(binding: Jsonb, key: str | None) -> None:
        c.execute(
            "insert into receipts values(%s,%s,%s,%s,%s,%s)",
            (binding, key, fingerprint, receipt, status, Jsonb(result)),
        )

    save(binding, key)
    if op == "sendSignal" and not old:
        save(Jsonb([scope, "signal", run]), b["signal_id"])
    return status, result
