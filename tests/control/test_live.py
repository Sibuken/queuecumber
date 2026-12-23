# SPDX-FileCopyrightText: Queuecumber contributors

"""Contract checks use actual TCP requests, application data and shared sessions."""

import http.client
import json
import os
import re
import secrets
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import psycopg
import pytest
from jsonschema import Draft202012Validator, FormatChecker

from examples.lab.fakecloud import FakeCloud
from examples.snapshot.setup_manual import setup_manual
from tests.control.contract import api, operations

if TYPE_CHECKING:
    from collections.abc import Iterator
    from http.client import HTTPResponse
    from pathlib import Path

ORIGIN = "http://127.0.0.1:8170"
WF = "cloud.prepare_snapshot.v1"
BASE = "/api/v1/clusters/east"
SCOPE = "?namespace=cloud&tenant_id=t"
SESSION = "/api/v1/session"


def db(cluster: str = "east") -> psycopg.Connection:
    """Open the test journal."""
    return psycopg.connect(
        os.environ["QC_" + cluster.upper()],
        autocommit=True,
        options="-c search_path=queuecumber,public -c statement_timeout=6000",
    )


KEYS = {name: secrets.token_urlsafe(32) for name in ("reader", "operator", "second")}
SECRET = secrets.token_urlsafe(32)


def access(*clusters: str) -> str:
    """Build the same startup configuration on each replica."""
    return json.dumps(
        [
            {
                "name": name,
                "key": key,
                "role": "read" if name == "reader" else "operator",
                "scopes": [
                    {"cluster": cluster, "namespace": "cloud", "tenant": tenant}
                    for cluster in clusters
                    for tenant in (("t",) if name == "reader" else ("t", ""))
                ],
                "workflows": [WF],
            }
            for name, key in KEYS.items()
        ],
    )


def operation(path: str, method: str) -> tuple[str, dict]:
    """Find a management API operation by name."""
    parts = path.split("?", maxsplit=1)[0].split("/")
    for op, (pattern, m, data) in operations.items():
        template = pattern.split("/")
        if (
            method.lower() == m
            and len(parts) == len(template)
            and all(
                t.startswith("{") or t == p
                for p, t in zip(parts, template, strict=True)
            )
        ):
            return op, data
    raise AssertionError(path)


def schema(node: dict) -> dict:
    """Resolve a contract schema."""
    if "$ref" in node:
        ref = node["$ref"]
        node = api
        for key in ref.split("/")[1:]:
            node = node[key]
    return node


def check(node: dict, value: object) -> None:
    """Validate the response against the API contract."""
    Draft202012Validator(
        {"components": api["components"], **node},
        format_checker=FormatChecker(),
    ).validate(value)


class Http:
    """Send requests to the test management server."""

    def __init__(self, user: str | None = None, port: int = 8170) -> None:
        """Prepare request headers and optionally sign in as the test user."""
        self.port = port
        self.headers = {"Origin": ORIGIN, "Content-Type": "application/json"}
        if user:
            self.login(KEYS[user])

    def login(self, token: str) -> None:
        """Open an authenticated test session."""
        value = self.request(SESSION, {"token": token})
        cookie = self.cookie
        assert cookie is not None
        assert all(
            v in cookie for v in ("Secure", "HttpOnly", "SameSite=Lax", "Path=/")
        )
        assert "Domain" not in cookie
        self.headers.update(
            {"Cookie": cookie.split(";")[0], "X-CSRF-Token": value["csrf"]},
        )

    def request(  # noqa: PLR0913 - Keep the documented keyword options explicit.
        self,
        path: str,
        body: object = None,
        status: int = 200,
        *,
        method: str | None = None,
        key: str | None = None,
        headers: dict | None = None,
        port: int | None = None,
    ) -> Any:  # noqa: ANN401 - Returns JSON or a live event stream.
        """Submit a request to the test API."""
        method = method or ("GET" if body is None else "POST")
        conn = http.client.HTTPConnection("127.0.0.1", port or self.port, timeout=8)
        hdr = self.headers.copy()
        if body is not None and path != SESSION:
            hdr["Idempotency-Key"] = key or str(uuid4())
        hdr.update(headers or {})
        conn.request(method, path, json.dumps(body) if body is not None else None, hdr)
        r = conn.getresponse()
        assert r.status == status, (method, path, r.status, r.read()[:300])
        assert r.getheader("Cache-Control") == "no-store"
        self.cookie = r.getheader("Set-Cookie")
        if self.cookie and "Max-Age=0" in self.cookie:
            self.headers.pop("Cookie", None)
            self.headers.pop("X-CSRF-Token", None)
        if r.getheader("Content-Type", "").startswith("text/event-stream"):
            return conn, r
        data = json.loads(r.read())
        conn.close()
        _op, spec = operation(path, method)
        response = schema(
            spec["responses"].get(str(status), spec["responses"]["default"]),
        )
        check(response["content"]["application/json"]["schema"], data)
        if body is not None and status < 300:
            check(
                schema(spec["requestBody"])["content"]["application/json"]["schema"],
                body,
            )
        return data


def start(
    client: Http,
    key: str | None = None,
    volume: str = "vol-17",
    status: int = 201,
) -> dict:
    """Submit work to the test deployment."""
    return client.request(
        BASE + "/runs" + SCOPE,
        {
            "workflow": WF,
            "version": "1",
            "input": {"volume_id": volume},
        },
        status,
        key=key,
    )


def test_ac501() -> None:
    client = Http()
    client.request(BASE + "/runs" + SCOPE, status=401)
    token = KEYS["reader"]
    client.login(token)
    Http().login(token)
    Http().request(SESSION, {"token": secrets.token_urlsafe(32)}, 401)
    Http().request(SESSION, {}, 422)
    client.request(SESSION, headers={"Authorization": "Bearer " + token}, status=403)
    client.request(
        SESSION,
        headers={"Cookie": client.headers["Cookie"] + "x"},
        status=401,
    )
    assert token not in client.headers["Cookie"]
    client.request(SESSION, headers={"X-Forwarded-User": "admin"}, status=403)
    client.request(SESSION, port=8171)
    client.request(BASE + "/runs?namespace=cloud&tenant_id=secret", status=404)
    client.request(BASE + "/runs" + SCOPE, {}, 403)
    client.request(
        SESSION,
        method="DELETE",
        headers={"Origin": "http://wrong"},
        status=403,
    )
    client.request(
        SESSION,
        method="DELETE",
        headers={"X-CSRF-Token": "wrong"},
        status=403,
    )
    client.request(SESSION, method="DELETE")
    client.request(SESSION, status=401, port=8171)


def test_ac502() -> None:
    c = Http("operator")
    key = str(uuid4())
    first = start(c, key)
    assert start(c, key, status=200)["run_id"] == first["run_id"]
    start(c, key, "different", 409)
    for workflow in ("cloud.unsafe.v1", "os.system", "cloud.create_snapshot.v1"):
        c.request(
            BASE + "/runs" + SCOPE,
            {"workflow": workflow, "version": "1", "input": {}},
            422,
        )
    for data in ({"input": {}}, {"unknown": "bad"}, {"reason": " "}):
        c.request(
            BASE + "/runs" + SCOPE,
            {
                "workflow": WF,
                "version": "1",
                "input": {"volume_id": "a"},
            }
            | data,
            422,
        )
    c.request(BASE + "/runs" + SCOPE + "&limit=201", status=400)
    catalog = BASE + "/workflows" + SCOPE
    for query in ("", "&search=PREPARE"):
        assert [w["workflow"] for w in c.request(catalog + query)["items"]] == [WF]
    assert not c.request(catalog + "&search=missing")["items"]
    assert not c.request(catalog + "&search=%25")["items"]
    with db() as conn:
        assert conn.execute(
            "select count(*) from snapshot_example.manual_operations where run_id=%s",
            (first["run_id"],),
        ).fetchone() == (1,)


@pytest.fixture(scope="module")
def panel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("panel")


@pytest.fixture(scope="module", autouse=True)
def servers(panel: Path) -> Iterator[list]:
    """Start the gateway processes for the test session."""
    for name in ("QC_EAST", "QC_WEST"):
        subprocess.run(
            ["queuecumber", "db", "migrate"],
            env=os.environ | {"QUEUECUMBER_LISTEN_DSN": os.environ[name]},
            check=True,
        )
    with db() as east:
        assert not east.execute(
            "select tablename from pg_tables where schemaname='queuecumber' "
            "and tablename=any(%s)",
            (
                [
                    "grants",
                    "login_codes",
                    "sessions",
                    "receipts",
                    "management_audit",
                    "audit",
                    "page_tokens",
                ],
            ),
        ).fetchall()
        setup_manual(east)
        setup_manual(east)
        assert east.execute(
            "select to_regclass('queuecumber.manual_operations')",
        ).fetchone() == (None,)
    perms = sorted({v["x-permission"] for _, _, v in operations.values()})
    config = {
        k: {
            "dsn_env": "QC_" + k.upper(),
            "permissions": perms
            if k == "east"
            else ["runs.read", "clusters.read", "runs.cancel"],
        }
        for k in ("east", "west")
    }
    processes = []
    try:
        for port in (8170, 8171):
            p = subprocess.Popen(
                ["queuecumber", "ui"],
                env=os.environ
                | {
                    "QUEUECUMBER_CLUSTERS": json.dumps(config),
                    "QUEUECUMBER_API_KEYS": access(*config),
                    "QUEUECUMBER_SESSION_SECRET": SECRET,
                    "QUEUECUMBER_UI_DIR": str(panel),
                    "QUEUECUMBER_WEBHOOKS": json.dumps(
                        {"east": {"ops": "http://127.0.0.1:8174/"}},
                    ),
                    "QUEUECUMBER_ORIGIN": ORIGIN,
                    "QUEUECUMBER_UI_PORT": str(port),
                },
            )
            processes.append(p)
            for _ in range(100):
                assert p.poll() is None
                try:
                    Http(port=port).request(SESSION, status=401)
                    break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                pytest.fail("API startup timeout")
        yield processes
    finally:
        for p in processes:
            p.terminate()
            p.wait(timeout=5)


def review_case(c: Http) -> tuple:
    """Create an unresolved activity for operator review."""
    run = start(c)["run_id"]
    attempt = str(uuid4())
    with db() as conn, conn.transaction():
        conn.execute("update runs set status='NEEDS_REVIEW' where run_id=%s", (run,))
        conn.execute("update commands set state='DONE' where run_id=%s", (run,))
        conn.execute(
            "insert into steps(run_id,step_id,handler,effect_id,state,policy) "
            "values(%s,'1','cloud.unsafe.v1','effect','NEEDS_REVIEW','{}')",
            (run,),
        )
        conn.execute(
            "insert into attempts(attempt_id,run_id,step_id,lease_until,"
            "attempt_deadline,token,state) values(%s,%s,'1',now(),now(),'{}',"
            "'LOST')",
            (attempt, run),
        )
        conn.execute(
            """select emit(%s,'{"event":"NeedsReview","step_id":"1"}',%s)""",
            (run, attempt),
        )
    item = next(
        i for i in c.request(BASE + "/reviews" + SCOPE)["items"] if i["run_id"] == run
    )
    return run, {
        "step_id": "1",
        "attempt_id": attempt,
        "effect_id": "effect",
        "expected_revision": item["revision"],
        "decision": "confirm_success",
        "result": "snap",
    }


def test_ac503() -> None:
    c = Http("operator")
    run, b = review_case(c)
    path = BASE + "/runs/" + run + "/review" + SCOPE
    key = str(uuid4())
    for bad, status in [
        ({"result": 42}, 422),
        ({"attempt_id": str(uuid4())}, 409),
        ({"effect_id": "wrong"}, 409),
    ]:
        c.request(path, b | bad, status)
    receipt = c.request(path, b, 202, key=key)
    Http("second", 8171).request(path, b | {"result": "different"}, 409)
    assert c.request(path, b, 202, key=key, port=8171) == receipt
    with db() as conn:
        assert conn.execute(
            "select count(*) from history where run_id=%s and "
            "data->>'event'='Resolved'",
            (run,),
        ).fetchone() == (1,)
        assert conn.execute(
            "select count(*) from attempts where run_id=%s",
            (run,),
        ).fetchone() == (1,)


def event(r: HTTPResponse) -> tuple | None:
    """Decode the next server-sent event."""
    kind = None
    while line := r.readline():
        if line.startswith(b"event:"):
            kind = line[6:].strip().decode()
        if line.startswith(b"data:"):
            value = json.loads(line[5:])
            check(api["components"]["schemas"]["StreamEvent"], value)
            return kind, value
    return None


def test_ac504(panel: Path) -> None:
    c = Http("operator")
    run = start(c)["run_id"]
    streams = [
        c.request(BASE + "/events" + SCOPE + "&run_id=" + run, port=8171)
        for _ in range(6)
    ]
    for _, r in streams:
        assert event(r)[0] == "snapshot"
    with db() as conn:
        assert (
            conn.execute(
                "select count(*) from pg_stat_activity where "
                "datname=current_database() and application_name='qc-control'",
            ).fetchone()[0]
            < 6
        )
        conn.execute(
            """select emit(%s,'{"event":"Test"}') from generate_series(1,3)""",
            (run,),
        )
    for _, r in streams:
        assert event(r)[0] == "reset"
        assert event(r)[1]["items"] == [c.request(BASE + "/runs/" + run + SCOPE)]
    (panel / "session-epoch").write_text(secrets.token_hex(32))
    c.request(SESSION, status=401)
    for conn, r in streams:
        assert event(r) is None
        conn.close()


def test_ac505() -> None:
    c = Http("operator")
    run = start(c)["run_id"]
    with db("west") as con:
        con.execute(
            "insert into runs(run_id,namespace,tenant,workflow,input) "
            "values(%s,'cloud','t',%s,'{}')",
            (run, WF),
        )
    conn, r = c.request("/api/v1/events" + SCOPE + "&clusters=east,west")
    assert {event(r)[1]["cluster_id"] for _ in range(2)} == {"east", "west"}
    conn.close()
    assert all(i["available"] for i in c.request("/api/v1/clusters")["items"])
    west = BASE.replace("east", "west") + "/runs/" + run
    c.request(west + "/input" + SCOPE, status=403)
    with psycopg.connect(
        os.environ["QC_WEST"],
        dbname="postgres",
        autocommit=True,
    ) as admin:
        try:
            admin.execute("alter database qc allow_connections false")
            admin.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity where "
                "datname='qc'",
            )
            c.request(west + SCOPE, status=503)
            c.request(west + "/cancel" + SCOPE, {}, 503)
            connection, resp = c.request(
                "/api/v1/events" + SCOPE + "&clusters=east,west",
                port=8171,
            )
            both = {msg["cluster_id"]: msg for _, msg in (event(resp), event(resp))}
            assert not both["west"]["available"]
            assert both["west"]["last_sync"]
            assert all(
                any(
                    v["run_id"] == run and v["cluster_id"] == name
                    for v in group["items"]
                )
                for name, group in both.items()
            )
            connection.close()
            assert c.request(BASE + "/runs/" + run + SCOPE)["state"] == "QUEUED"
            states = {
                s["cluster_id"]: s for s in c.request("/api/v1/clusters")["items"]
            }
            assert states["east"]["available"]
            assert not states["west"]["available"]
            assert states["west"]["last_sync"]
            start(c)
        finally:
            admin.execute("alter database qc allow_connections true")


def test_ac506() -> None:
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            received.append(
                json.loads(self.rfile.read(int(self.headers["Content-Length"]))),
            )
            if len(received) > 1:
                self.send_error(503)

    c = Http("operator")
    with HTTPServer(("127.0.0.1", 8174), Handler) as server, db() as conn:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            conn.execute("insert into destinations values('cloud','t','ops')")
            run, _ = review_case(c)
            with conn.transaction(force_rollback=True):
                conn.execute(
                    """
                        select emit(%s,
                            '{"event":"WorkflowFailed","value":"private"}') from
                            generate_series(1,2)
                        """,
                    (run,),
                )
                assert conn.execute(
                    "select total from outbox where kind='WorkflowFailed'",
                ).fetchone() == (2,)
            assert not conn.execute(
                "select 1 from outbox where kind='WorkflowFailed'",
            ).fetchone()
            for _ in range(100):
                items = c.request(BASE + "/notifications" + SCOPE)["items"]
                if items and items[0]["state"] == "exhausted":
                    break
                time.sleep(0.1)
            assert len(received) == items[0]["attempts"] == 3
            assert {x["event_id"] for x in received} == {items[0]["event_id"]}
            assert "vol-17" not in str(received)
            assert c.request(BASE + "/runs/" + run + SCOPE)["state"] == "NEEDS_REVIEW"
        finally:
            server.shutdown()


def cli(*args: str, data: str = "", success: bool = True) -> dict | str:
    """Run a management CLI command."""
    token = KEYS["operator"]
    result = subprocess.run(
        ["queuecumber", *args, "--token-stdin", "--json"],
        check=False,
        input=token + "\n" + data,
        capture_output=True,
        text=True,
        timeout=12,
    )
    assert token not in result.stdout + result.stderr
    assert (result.returncode == 0) == success, result.stderr
    return json.loads(result.stdout) if success else result.stderr


def test_ac502_cli() -> None:
    flags = ["--cluster", "east", "--namespace", "cloud", "--tenant", "t"]
    args = [
        "run",
        "start",
        WF,
        *flags,
        "--workflow-version",
        "1",
        "--input-file",
        "-",
        "--idempotency-key",
        str(uuid4()),
    ]
    data = '{"volume_id":"cli"}'
    run = cli(*args, data=data)["run_id"]
    assert cli(*args, data=data)["run_id"] == run
    assert cli("run", "get", run, *flags)["run_id"] == run
    assert "UNREGISTERED" in cli(
        "run",
        "start",
        "os.system",
        *args[3:],
        data=data,
        success=False,
    )


def _check_log_visibility(c: Http, path: str, attempt: str) -> None:
    response = c.request(path)
    assert response["items"][0]["message"] == "safe"
    assert response["availability"] == "partial"
    with db() as con:
        con.execute(
            "update log_buffers set entries=null, evicted=true where attempt_id=%s",
            (attempt,),
        )
        response = c.request(path)
        assert response["availability"] == "evicted"
        assert response["items"] == []
        con.execute(
            "update log_buffers set expires_at=now() where attempt_id=%s",
            (attempt,),
        )
        assert c.request(path)["availability"] == "expired"


def test_ac501_objects_and_ac502_pages() -> None:
    reader = Http("reader")
    c = Http("operator")
    run, case = review_case(c)
    other = start(c)["run_id"]
    attempt = case["attempt_id"]
    root = BASE + "/runs/" + run
    logs = "/attempts/" + attempt + "/logs" + SCOPE
    foreign = str(uuid4())
    with db() as con:
        con.execute(
            "insert into runs(run_id,namespace,tenant,workflow,input) "
            "values(%s,'cloud','secret',%s,'{}')",
            (foreign, WF),
        )
        con.execute(
            """
                insert into log_buffers values(%s,now(),true,
                '[{"entry_id":"e","level":"info","message":"safe",
                 "timestamp":"2026-01-01T00:00:00Z"}]',
                now()+interval '3 days')
                """,
            (attempt,),
        )
        con.execute(
            """
                insert into graph_nodes values(%s,'1','snapshot','{prepare}',
                    '[{"kind":"RUNNING","start_at":"2026-01-01T00:00:00Z"}]',null)
                """,
            (run,),
        )
        con.execute(
            """update runs set result='{"token":"private"}' where run_id=%s""",
            (run,),
        )
    reader.request(BASE + "/runs/" + foreign + SCOPE, status=404)
    c.request(BASE + "/runs/" + other + logs, status=404)
    reader.request(root + logs, status=403)
    _check_log_visibility(c, root + logs, attempt)
    for action in ("input", "result"):
        reader.request(root + "/" + action + SCOPE, status=403)
    assert c.request(root + "/input" + SCOPE)["value"] == {"volume_id": "vol-17"}
    assert c.request(root + "/result" + SCOPE)["value"] == {"token": "***"}
    graph = root + "/graph" + SCOPE + "&attempt_id="
    assert reader.request(graph + attempt)["nodes"][0]["step_id"] == "1"
    assert reader.request(graph + str(uuid4()))["nodes"] == []
    reader.request(graph + "invalid", status=400)
    reader.request(
        BASE + "/runs/" + foreign + "/graph" + SCOPE + "&attempt_id=" + attempt,
        status=404,
    )
    assert reader.request(root + "/graph" + SCOPE)["nodes"][0]["predecessors"] == [
        "prepare",
    ]
    assert "private" not in str(reader.request(root + SCOPE))
    history = root + "/history" + SCOPE + "&limit=1"
    first = c.request(history)
    assert (
        c.request(history + "&cursor=" + first["next_cursor"])["items"][0]["seq"]
        > first["items"][0]["seq"]
    )
    page = BASE + "/runs" + SCOPE + "&limit=1"
    first = c.request(page)
    cursor = page + "&cursor=" + first["next_cursor"]
    second = c.request(cursor)
    assert second["items"] != first["items"]
    assert c.request(cursor, port=8171)["items"] == second["items"]
    c.request(cursor + "x", status=400)
    reader.request(cursor, status=400)
    c.request(cursor + "&state=FAILED", status=400)
    c.request(page + "&view=children", status=400)
    c.request(page + "&parent_run_id=" + run, status=400)
    c.request(page + "&url=http://db", status=400)
    c.request(page + "&since=bad", status=400)
    assert all(
        r["state"] == "NEEDS_REVIEW"
        for r in c.request(page + "&state=NEEDS_REVIEW")["items"]
    )
    c.request(BASE + "/runs/" + other + "/cancel" + SCOPE, {}, 202)
    with db() as con:
        con.execute(
            "update runs set status='NON_DETERMINISTIC' where run_id=%s",
            (run,),
        )
    c.request(root + "/review" + SCOPE, case, 409)


def test_ac502_signal_rerun() -> None:
    c = Http("operator")
    with db() as conn:
        run = str(uuid4())
        conn.execute(
            """
                select apply('start',jsonb_build_object('run',%s::text,'key',
                    %s::text,'namespace','cloud','tenant','t','workflow',
                    'cloud.approval.v1','input',jsonb_build_object('volume_id',
                    'v')))
                """,
            (run, run),
        )
        path = BASE + "/runs/" + run + "/signals" + SCOPE
        signal = {
            "signal_id": "s",
            "signal_type": "builtins.str",
            "payload": "yes",
        }
        c.request(path, signal | {"payload": 1}, 422)
        receipt = c.request(path, signal, 202)
        assert c.request(path, signal, 202) == receipt
        alias = str(uuid4())
        assert c.request(path, signal, 202, key=alias) == receipt
        assert c.request(path, signal, 202, key=alias, port=8171) == receipt
        c.request(path, signal | {"payload": "no"}, 409, key=alias)
        assert conn.execute(
            "select count(*) from command_receipts "
            "where binding->>2=%s and signal_id='s'",
            (run,),
        ).fetchone() == (1,)
        c.request(path, signal | {"payload": "no"}, 409)
        conn.execute("""select close_run(%s,'{"failure":"FAILED"}')""", (run,))
        c.request(path, signal | {"signal_id": "new"}, 422)
        rerun = BASE + "/runs/" + run + "/reruns" + SCOPE
        payload = {"failed_only": False}
        result = c.request(rerun, payload, 202)
        assert result["run_id"] != run
        c.request(rerun, payload, 409)


def test_ac502_attention_scope() -> None:
    path = BASE + "/attention" + SCOPE
    counts = Http("reader").request(path)
    assert set(counts) == {"errors", "review", "divergence"}
    counts = Http("operator").request(path)
    assert {"effects", "delivery", "unavailable", "drains"} <= counts.keys()
    assert all(0 <= n <= 100 for n in counts.values())


def test_ac503_preview_schedule() -> None:
    c = Http("operator")
    path = BASE + "/schedule-preview" + SCOPE + "&zone=UTC"
    c.request(path, status=400)
    Http("reader").request(path + "&interval_ms=60000", status=403)
    c.request(path + "&interval_ms=60000&cron=invalid", status=400)
    c.request(path + "&interval_ms=0", status=400)
    c.request(path + "&cron=no", status=422)
    c.request(path.replace("UTC", "Missing") + "&interval_ms=500", status=422)
    assert len(c.request(path + "&interval_ms=60000")["times"]) == 5
    assert len(c.request(path + "&at=2099-01-01T10:00:00Z")["times"]) == 1
    cron = c.request(path + "&cron=0+10+*+*+*")["times"]
    assert len(cron) == len(set(cron)) == 5
    assert all("10:00:00" in t for t in cron)


def test_ac503_schedule() -> None:
    c = Http("operator")
    path = BASE + "/schedules"
    b = {
        "expected_version": 0,
        "id": "nightly",
        "workflow": WF,
        "version": "1",
        "input": {"volume_id": "schedule"},
        "zone": "UTC",
        "misfire": "SKIP",
        "overlap": "LATEST",
        "catch_up": 1,
        "interval_ms": 600000,
    }
    c.request(path + SCOPE, b, 202)
    c.request(path + SCOPE, b, 409)
    assert c.request(path + SCOPE)["items"][0]["owner"] == "api"
    for i, verb in enumerate(("pause", "resume"), 1):
        c.request(
            path + "/nightly/" + verb + SCOPE,
            {"expected_version": i},
            202,
        )
        item = c.request(path + "/nightly" + SCOPE)
        assert item["paused"] == (i == 1)
        assert item["version"] == i + 1


def test_ac502_queue_timing() -> None:
    c = Http("operator")
    run = start(c)["run_id"]
    path = BASE + "/queues?namespace=cloud"
    with db() as conn:

        def update(retry_minutes: int | None) -> list[dict]:
            conn.execute(
                """
                    update commands
                    set due_at=case when %s then 'infinity' else now()
                        -interval '1 hour' end,
                    retry_at=now()+%s::int*interval '1 minute'
                    where run_id=%s
                    """,
                (retry_minutes is None, retry_minutes, run),
            )
            return c.request(path)["items"]

        try:
            rows = update(10)
            rate = next(row for row in rows if row["reason"] == "RATE")
            assert rate["age_seconds"] == 0
            assert rate["next_due_at"]
            output = cli("queue", "list", "--cluster", "east", "--namespace", "cloud")
            assert rate in output["items"]
            rows = update(None)
            window = next(row for row in rows if row["reason"] == "WINDOW")
            assert window["age_seconds"] == 0
            assert "next_due_at" not in window
            rows = update(-5)
            assert any(300 <= row["age_seconds"] < 315 for row in rows)
        finally:
            conn.execute(
                "select apply('cancel', jsonb_build_object('run',%s::uuid))",
                (run,),
            )


def test_ac502_infrastructure() -> None:
    c = Http("operator")
    q = "?namespace=cloud"
    for url in ("/workers", "/deployments/cloud", "/queues", "/limits", "/capacity"):
        Http("reader").request(BASE + url + q, status=404)
        c.request(BASE + url + q)
    session = str(uuid4())
    with db() as conn:
        conn.execute(
            """
                insert into worker_sessions(id,node,build,handlers,active,
                    expires_at,ready,slots,manifest)
                select %s,'test','test',jsonb_agg(name),true,now()
                    +interval '1 minute',true,
                    '{"workflow":1,"async_io":1,"isolated":1,"blocking_io":1}',
                    jsonb_object_agg(name,registration_id) from catalog
                """,
            (session,),
        )
        pools = c.request(BASE + "/capacity" + q)["items"]
        assert any(p["pool"] == "workflow" and p["free"] >= 1 for p in pools)
        b = {"expected_generation": 1, "build_id": "test"}
        path = BASE + "/deployments/cloud/activate" + q
        assert c.request(path, b)["generation"] == 2
        c.request(path, b, 409)
        path = BASE + "/workers/" + session + "/drain" + q
        c.request(path, {"expected_generation": 1}, 409)
        c.request(path, {"expected_generation": 2}, 202)
        conn.execute(
            "update deployments set build='001',generation=3 where namespace='cloud'",
        )


def test_ac504_mutation_during_snapshot() -> None:
    c = Http("operator")
    run = start(c)["run_id"]
    path = BASE + "/events" + SCOPE + "&run_id=" + run
    with db() as lock, db() as writer, ThreadPoolExecutor(1) as pool:
        with lock.transaction():
            lock.execute("lock table timers in access exclusive mode")
            future = pool.submit(c.request, path)
            for _ in range(150):
                if (
                    writer.execute(
                        "select from pg_locks where "
                        "relation='timers'::regclass and not granted",
                    ).fetchone()
                    is not None
                ):
                    break
                time.sleep(0.02)
            else:
                pytest.fail("snapshot barrier")
            writer.execute("""select emit(%s,'{"event":"DuringRead"}')""", (run,))
        conn, r = future.result(timeout=6)
        snapshot = event(r)[1]["items"][0]
        kind, change = event(r)
        assert kind == "changed"
        assert change["revision"] == snapshot["revision"] + 1
        writer.execute("select pg_notify('qc_changes','')")
        writer.execute("""select emit(%s,'{"event":"Next"}')""", (run,))
        assert event(r)[1]["revision"] == change["revision"] + 1
        # A concurrent writer owns the hint and may roll back. The open SSE
        # stream must still converge without another commit or a reconnect.
        with lock.transaction(force_rollback=True):
            lock.execute("select pg_advisory_xact_lock(17439003)")
            writer.execute("""select emit(%s,'{"event":"Coalesced"}')""", (run,))
        assert event(r)[1]["revision"] == change["revision"] + 2
        r.close()
        conn.close()
        writer.execute("""select emit(%s,'{"event":"Disconnected"}')""", (run,))
        conn, r = c.request(path, port=8171)
        assert event(r)[1]["items"] == [c.request(BASE + "/runs/" + run + SCOPE)]
        r.close()
        conn.close()


def test_ac503_lost_reply() -> None:
    c = Http("operator")
    run, b = review_case(c)
    b.pop("result")
    b.update(decision="confirm_failure", error_code="CHECK_FAILED")
    path = BASE + "/runs/" + run + "/review" + SCOPE
    key = str(uuid4())
    conn = http.client.HTTPConnection("127.0.0.1", 8170, timeout=6)
    conn.request("POST", path, json.dumps(b), c.headers | {"Idempotency-Key": key})
    assert conn.getresponse().status == 202
    conn.close()
    Http("reader").request(path, b, 403, key=key, port=8171)
    previous = c.request(path, b, 202, key=key, port=8171)
    with db() as d:
        assert d.execute(
            "select data->>'decision',data->>'outcome' from history "
            "where run_id=%s and data->>'event'='Resolved'",
            (run,),
        ).fetchall() == [(previous["receipt_id"], "confirm_failure")]
        assert d.execute(
            "select result from steps where run_id=%s and step_id='1'",
            (run,),
        ).fetchone() == ({"failure": "CHECK_FAILED"},)


def test_ac502_group_filters() -> None:
    c = Http("operator")
    run = start(c)["run_id"]
    with db() as conn, conn.transaction():
        conn.execute(
            """
                with inserted as (insert into runs(run_id,namespace,tenant,
                    workflow,input,status,closed_at)
                select gen_random_uuid(),'cloud','t',%s,'{}',case when i<=97 then
                    'SUCCEEDED' else 'FAILED' end,now() from generate_series(1,
                    100) i returning run_id)
                insert into children(parent,path,child) select %s,run_id::text,
                    run_id from inserted
                """,
            (WF, run),
        )
        conn.execute(
            "update runs set status='SUCCEEDED',closed_at=now() where run_id=%s",
            (run,),
        )
    page = BASE + "/runs" + SCOPE
    assert next(
        i for i in c.request(page + "&has_errors=true")["items"] if i["run_id"] == run
    )["summary"] == {"succeeded": 97, "failed": 3}
    assert (
        len(
            c.request(page + "&view=children&parent_run_id=" + run + "&state=FAILED")[
                "items"
            ],
        )
        == 3
    )
    assert len(c.request(page + "&view=flat&limit=200")["items"]) >= 101


def test_ac501_bearer_and_rotation(panel: Path) -> None:
    client = Http("operator")
    token = KEYS["operator"]
    bearer = Http()
    bearer.headers = {
        "Authorization": "Bearer " + token,
        "Content-Type": "application/json",
    }
    session = bearer.request(SESSION)
    assert session["subject"] == "operator"
    assert "csrf" not in session
    assert not bearer.cookie
    for header in ("X-QC-Subject", "X-QC-Proxy", "X-Forwarded-User"):
        bearer.request(SESSION, headers={header: "operator"}, status=403)
    bearer.request(SESSION, status=401, headers={"Authorization": "Bearer wrong"})
    assert start(bearer)["run_id"]
    cfg = {"east": {"dsn_env": "QC_EAST", "permissions": ["runs.read"]}}
    rotated = secrets.token_urlsafe(32)
    process = subprocess.Popen(
        ["queuecumber", "ui"],
        env=os.environ
        | {
            "QUEUECUMBER_CLUSTERS": json.dumps(cfg),
            "QUEUECUMBER_ORIGIN": ORIGIN,
            "QUEUECUMBER_API_KEYS": access("east").replace(token, rotated),
            "QUEUECUMBER_SESSION_SECRET": SECRET,
            "QUEUECUMBER_UI_DIR": str(panel),
            "QUEUECUMBER_UI_PORT": "8173",
        },
    )
    try:
        for _ in range(100):
            assert process.poll() is None
            try:
                client.request(SESSION, port=8173, status=401)
                break
            except ConnectionRefusedError:
                time.sleep(0.03)
        else:
            pytest.fail("replica startup")
        bearer.request(SESSION, port=8173, status=401)
        Http("reader").request(SESSION, port=8173)
        new = Http(port=8173)
        new.login(rotated)
        new.request(BASE + "/runs" + SCOPE)
        new.request(BASE + "/runs" + SCOPE, {}, 403)
    finally:
        process.terminate()
        process.wait(timeout=5)


def test_ac502_all_denied() -> None:

    # Valid routes with no credential must all reject before object lookup.
    for op, (pattern, method, spec) in operations.items():
        if op in ("login", "logout", "sessionStatus"):
            continue
        path = re.sub(r"{[^}]+}", str(uuid4()), pattern.replace("{cluster_id}", "east"))
        params = api["paths"][pattern].get("parameters", []) + spec.get(
            "parameters",
            [],
        )
        names = {schema(p)["name"] for p in params}
        if "namespace" in names:
            path += "?namespace=cloud"
        if "tenant_id" in names:
            path += "&tenant_id=t"
        if "zone" in names:
            path += "&zone=UTC&interval_ms=60000"
        if "clusters" in names:
            path += "&clusters=east"
        Http().request(
            path,
            {} if method == "post" else None,
            401,
            headers={"X-CSRF-Token": "untrusted"},
        )


def test_management_retention() -> None:
    key = str(uuid4())
    start(Http("operator"), key)
    with db() as conn, conn.transaction():
        receipt = conn.execute(
            "update command_receipts set at=now()-interval '91 days' "
            "where request_hashes ? %s returning decision",
            (key,),
        ).fetchone()[0]
        conn.execute("select cleanup(now(),32)")
        assert not conn.execute(
            "select 1 from command_receipts where decision=%s",
            (receipt,),
        ).fetchone()


def test_ac502_retention() -> None:
    c = Http("operator")
    key = str(uuid4())
    run = start(c, key)["run_id"]
    with db() as conn, conn.transaction():
        conn.execute("""select close_run(%s,'{"success":"done"}')""", (run,))
        conn.execute("delete from history where run_id=%s", (run,))
    original = start(c, key, status=200)
    assert original["run_id"] == run
    assert not original["history_available"]
    c.request(BASE + "/runs/" + run + SCOPE, status=410)


def test_no_management_audit() -> None:
    client = Http("operator")
    conn = http.client.HTTPConnection("127.0.0.1", client.port, timeout=5)
    try:
        conn.request("GET", BASE + "/audit" + SCOPE, headers=client.headers)
        assert conn.getresponse().status == 404
    finally:
        conn.close()
    assert "listAudit" not in operations


def test_ac502_cli_memory_and_uncertain_outcome() -> None:
    token = KEYS["operator"]
    args = [
        ["auth", "status"],
        ["cluster", "list"],
        [
            "workflow",
            "list",
            "--namespace",
            "cloud",
            "--tenant",
            "t",
            "--cluster",
            "east",
        ],
        ["auth", "logout"],
    ]
    result = subprocess.run(
        ["queuecumber", "auth", "login", "--token-stdin"],
        input=token + "\n" + "\n".join(map(json.dumps, args)),
        text=True,
        capture_output=True,
        timeout=10,
        check=True,
    )
    assert token not in result.stdout + result.stderr
    assert "csrf" not in result.stdout
    login, status, clusters, workflows, logout = map(
        json.loads,
        result.stdout.splitlines(),
    )
    assert login["subject"] == status["subject"]
    assert logout["signed_out"]
    assert len(clusters["items"]) == 2
    assert workflows["items"][0]["workflow"] == WF

    class Disconnect(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == SESSION:
                self.send_response(200)
                self.send_header("Set-Cookie", "dummy=private")
                self.end_headers()
                self.wfile.write(b'{"csrf":"private"}')

    with HTTPServer(("127.0.0.1", 0), Disconnect) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            result = subprocess.run(
                [
                    "queuecumber",
                    "run",
                    "cancel",
                    str(uuid4()),
                    "--cluster",
                    "east",
                    "--namespace",
                    "cloud",
                    "--tenant",
                    "t",
                    "--idempotency-key",
                    "recover-original",
                    "--token-stdin",
                ],
                check=False,
                input="dummy\n",
                text=True,
                capture_output=True,
                timeout=10,
                env=os.environ
                | {"QUEUECUMBER_API": "http://127.0.0.1:" + str(server.server_port)},
            )
            assert result.returncode
            assert "recover-original" in result.stderr
            assert "private" not in result.stderr
        finally:
            server.shutdown()


def test_failed_manual_callback_rolls_back_start_and_receipt() -> None:
    client = Http("operator")
    key = str(uuid4())
    with db() as c:
        c.execute(
            "alter table snapshot_example.manual_operations "
            "add constraint reject_test_volume "
            "check(volume_id <> 'vol-rollback')",
        )
        try:
            start(client, key, "vol-rollback", 409)
            assert c.execute(
                "select count(*) from runs where input->>'volume_id'='vol-rollback'",
            ).fetchone() == (0,)
            assert c.execute(
                "select count(*) from command_receipts where request_hashes ? %s",
                (key,),
            ).fetchone() == (0,)
        finally:
            c.execute(
                "alter table snapshot_example.manual_operations "
                "drop constraint reject_test_volume",
            )
    accepted = start(client, key, "vol-rollback")
    assert accepted["outcome"] == "created"


def test_concurrent_manual_start_uses_one_transaction() -> None:
    key = str(uuid4())
    body = {
        "workflow": WF,
        "version": "1",
        "input": {"volume_id": "vol-concurrent"},
    }
    clients = [Http("operator", port) for port in (8170, 8171)]
    ready = threading.Barrier(len(clients), timeout=5)

    def send(client: Http) -> tuple[int, str]:
        conn = http.client.HTTPConnection("127.0.0.1", client.port, timeout=8)
        try:
            ready.wait()
            conn.request(
                "POST",
                BASE + "/runs" + SCOPE,
                json.dumps(body),
                client.headers | {"Idempotency-Key": key},
            )
            response = conn.getresponse()
            return response.status, json.loads(response.read())["run_id"]
        finally:
            conn.close()

    with ThreadPoolExecutor(2) as pool:
        first, second = pool.map(send, clients)
    assert {first[0], second[0]} == {200, 201}
    assert first[1] == second[1]
    with db() as c:
        assert c.execute(
            "select count(*) from snapshot_example.manual_operations where run_id=%s",
            (first[1],),
        ).fetchone() == (1,)
        assert c.execute(
            "select count(*) from command_receipts "
            "where request_hashes ? %s and binding->>1='startWorkflow'",
            (key,),
        ).fetchone() == (1,)


def test_native_cli_hides_csrf() -> None:
    result = subprocess.run(
        ["queuecumber", "auth", "status", "--token-stdin"],
        env=os.environ
        | {
            "QUEUECUMBER_API": "http://127.0.0.1:8171",
            "QUEUECUMBER_ORIGIN": ORIGIN,
        },
        input=KEYS["reader"] + "\n",
        text=True,
        capture_output=True,
        timeout=10,
        check=True,
    )
    assert json.loads(result.stdout)["subject"] == "reader"
    assert "csrf" not in result.stdout


def test_projection_requires_a_scoped_grant() -> None:
    route = BASE + "/queues?namespace=cloud"
    Http().request(route, status=401)
    Http("reader").request(route, status=404)
    operator = Http("operator")
    operator.request(route.replace("east", "west"), status=403)
    operator.request(route.replace("cloud", "other"), status=404)
    operator.request(route, body={}, method="GET", status=400)
    assert "items" in operator.request(route)


def test_native_gateway_without_python(tmp_path: Path) -> None:
    """A standalone server can verify sessions, query, stream and write in Rust."""
    from queuecumber._runtime.catalog import export  # noqa: PLC0415

    binary = shutil.which("queuecumber")
    assert binary
    catalog = tmp_path / "catalog.json"
    catalog.write_text(json.dumps(export()))
    config = {
        "east": {
            "dsn_env": "QC_EAST",
            "permissions": [
                "catalog.read",
                "runs.read",
                "runs.start",
                "runs.cancel",
            ],
        },
    }
    process = subprocess.Popen(
        [binary, "ui"],
        env=os.environ
        | {
            "PATH": str(tmp_path),
            "QUEUECUMBER_APP": "unused:missing",
            "QUEUECUMBER_CATALOG_FILE": str(catalog),
            "QUEUECUMBER_API_KEYS": access(*config),
            "QUEUECUMBER_CLUSTERS": json.dumps(config),
            "QUEUECUMBER_ORIGIN": ORIGIN,
            "QUEUECUMBER_UI_PORT": "8175",
        },
    )
    try:
        client = Http(port=8175)
        for _ in range(100):
            assert process.poll() is None
            try:
                client.request(SESSION, status=401)
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        client.login(KEYS["operator"])
        assert client.request(BASE + "/workflows" + SCOPE)["items"][0]["workflow"] == WF
        start_key = str(uuid4())
        run = start(Http("operator"), start_key)["run_id"]
        assert start(client, start_key, status=200)["run_id"] == run
        start(client, start_key, "other", 409)
        url = BASE + "/runs/" + run
        assert client.request(url + SCOPE)["run_id"] == run
        connection, response = client.request(
            BASE + "/events" + SCOPE + "&run_id=" + run,
        )
        try:
            assert event(response)[0] == "snapshot"
        finally:
            connection.close()
        key = str(uuid4())
        body = {}
        accepted = client.request(url + "/cancel" + SCOPE, body, 202, key=key)
        assert (
            Http("operator").request(url + "/cancel" + SCOPE, body, 202, key=key)
            == accepted
        )
        client.request(SESSION, method="DELETE")
        client.request(SESSION, status=401)
    finally:
        process.terminate()
        process.wait(timeout=5)


def test_ac501_probe_and_api_outage(servers: list) -> None:
    cloud = FakeCloud()
    cloud.request("reset", hold=True)
    c = Http("operator")
    run = start(c, volume="offline")["run_id"]
    with db() as conn:
        conn.execute(
            "update commands set due_at='infinity' where run_id<>%s and state='READY'",
            (run,),
        )
    p = subprocess.Popen(["queuecumber", "worker", "start"], stdout=subprocess.DEVNULL)
    try:
        for _ in range(250):
            assert p.poll() is None
            if cloud.request("stats")["create_calls"]:
                break
            time.sleep(0.05)
        else:
            pytest.fail("worker did not enter activity")
        probe = http.client.HTTPConnection("127.0.0.1", 8080, timeout=3)
        probe.request(
            "POST",
            BASE + "/runs/" + run + "/cancel" + SCOPE,
            "{}",
            c.headers,
        )
        assert probe.getresponse().status == 404
        probe.close()
        for server_process in servers:
            server_process.terminate()
            server_process.wait(timeout=5)
        cloud.request("release")
        with db() as conn:
            for _ in range(350):
                if conn.execute(
                    "select status from runs where run_id=%s",
                    (run,),
                ).fetchone() == ("SUCCEEDED",):
                    break
                time.sleep(0.05)
            else:
                pytest.fail("API outage blocked completion")
        assert cloud.request("stats")["create_calls"] == 1
    finally:
        cloud.request("release")
        p.terminate()
        p.wait(timeout=10)
