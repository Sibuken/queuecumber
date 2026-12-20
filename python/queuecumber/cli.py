# SPDX-FileCopyrightText: Queuecumber contributors

"""Management CLI. Session credentials live only in this process."""

import json
import sys
from http import HTTPStatus
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from typing import TYPE_CHECKING, Any, Never
from urllib.parse import quote, urlencode, urlsplit

from .settings import ClientSettings

if TYPE_CHECKING:
    from http.client import HTTPResponse

ROUTES = {
    "auth status": "session",
    "auth logout": "session",
    "auth login": "session",
    "cluster list": "clusters",
    "cluster watch": "events",
    "workflow list": "workflows",
    "run start": "runs",
    "run list": "runs",
    "run watch": "events",
    "run get": "runs/{}",
    "run logs": "runs/{}/attempts/{}/logs",
    "worker list": "workers",
    "worker drain": "workers/{}/drain",
    "deployment get": "deployments/{}",
    "deployment activate": "deployments/{}/activate",
    "review list": "reviews",
    "audit list": "audit",
    "queue list": "queues",
    "limit list": "limits",
    "schedule list": "schedules",
    "schedule get": "schedules/{}",
    "schedule apply": "schedules",
    "schedule pause": "schedules/{}/pause",
    "schedule resume": "schedules/{}/resume",
    "notification list": "notifications",
}
for action in (
    "history",
    "graph",
    "input",
    "result",
    "cancel",
    "review",
    "rerun",
    "signal",
):
    ROUTES["run " + action] = "runs/{}/" + {"signal": "signals", "rerun": "reruns"}.get(
        action,
        action,
    )


def read_json(path: str) -> dict:
    """Load a JSON argument from a file or standard input."""
    return json.loads(sys.stdin.read() if path == "-" else Path(path).read_text())


def _read_events(r: HTTPResponse) -> Never:
    kind = ""
    while line := r.readline():
        if line.startswith(b"event:"):
            kind = line[6:].strip().decode()
        if line.startswith(b"data:"):
            print(
                json.dumps({"event": kind, "data": json.loads(line[5:])}),
                flush=True,
            )
    raise OSError


def _arguments(args: list[str]) -> tuple[dict, list[str]]:
    rest = iter(args[2:])
    opts: dict[str, Any] = {}
    positional = []
    for arg in rest:
        if arg == "--json":
            continue
        if arg.startswith("--"):
            k = arg[2:].replace("-", "_")
            if k in opts:
                raise ValueError
            opts[k] = True if k == "failed_only" else next(rest)
        else:
            positional.append(arg)
    return opts, positional


def _query(cmd: str, route: str, opts: dict, positional: list[str]) -> tuple[str, dict]:
    q = {}
    if not cmd.startswith(("auth ", "cluster ")):
        route = "clusters/" + quote(opts.pop("cluster"), safe="") + "/" + route
    if not cmd.startswith("auth ") and cmd != "cluster list":
        q["namespace"] = opts.pop("namespace")
    if "tenant" in opts:
        q["tenant_id"] = opts.pop("tenant")
    if cmd == "run watch" and positional:
        q["run_id"] = positional.pop(0)
    if cmd == "run logs":
        positional.append(opts.pop("attempt"))
    for k in (
        "view",
        "state",
        "has_errors",
        "since",
        "until",
        "parent_run_id",
        "workflow",
        "cursor",
        "limit",
        "clusters",
    ):
        if k in opts:
            q[k] = opts.pop(k)
    return route, q


def _add_metadata(body: dict, opts: dict) -> None:
    for k in ("expected_generation", "expected_version", "expected_revision"):
        if k in opts:
            body[k] = int(opts.pop(k))
    for k in (
        "decision",
        "step_id",
        "attempt_id",
        "effect_id",
        "error_code",
        "signal_id",
        "signal_type",
        "build_id",
    ):
        if k in opts:
            body[k] = opts.pop(k)


def _body(cmd: str, opts: dict, positional: list[str], key: str | None) -> dict | None:
    body = None
    if cmd in (
        "run start",
        "run cancel",
        "run rerun",
        "run signal",
        "run review",
        "worker drain",
        "deployment activate",
        "schedule apply",
        "schedule pause",
        "schedule resume",
    ):
        if not key:
            raise ValueError
        body = {"reason": opts.pop("reason")}
        if cmd == "run start":
            body.update(
                workflow=positional.pop(0),
                version=opts.pop("workflow_version"),
                input=read_json(opts.pop("input_file")),
            )
        if cmd == "run rerun":
            body["failed_only"] = opts.pop("failed_only", False)
        if cmd == "run signal":
            body["payload"] = read_json(opts.pop("input_file"))
        if cmd == "schedule apply":
            body.update(read_json(opts.pop("input_file")))
        if "result_file" in opts:
            body["result"] = read_json(opts.pop("result_file"))
        _add_metadata(body, opts)
    return body


class Client:
    """Maintain an authenticated management session for CLI commands."""

    def __init__(self) -> None:
        """Validate the origin and initialize an empty session."""
        settings = ClientSettings()
        api = settings.api
        self.url = urlsplit(api)
        if (
            not self.url.hostname
            or self.url.username
            or self.url.path
            or self.url.query
            or self.url.fragment
        ):
            raise ValueError
        if self.url.scheme != "https" and not (
            self.url.scheme == "http"
            and self.url.hostname in ("localhost", "127.0.0.1")
        ):
            raise ValueError
        self.headers = {
            "Content-Type": "application/json",
            "Origin": settings.origin if settings.origin is not None else api,
        }

    def request(
        self,
        method: str,
        path: str,
        body: dict | None = None,
        key: str | None = None,
    ) -> dict:
        """Perform an authenticated request and handle gateway errors."""
        factory = HTTPSConnection if self.url.scheme == "https" else HTTPConnection
        conn = factory(self.url.hostname or "", self.url.port, timeout=12)
        headers = self.headers.copy()
        if key:
            headers["Idempotency-Key"] = key
        try:
            conn.request(
                method,
                "/api/v1/" + path,
                json.dumps(body) if body is not None else None,
                headers,
            )
            r = conn.getresponse()
            if r.getheader("Content-Type", "").startswith("text/event-stream"):
                _read_events(r)
            data = json.load(r)
            if not HTTPStatus.OK <= r.status < HTTPStatus.MULTIPLE_CHOICES:
                print(data.get("code", "HTTP_ERROR"), file=sys.stderr)
                if data.get("code") == "NO_CAPACITY":
                    print("no ready compatible capacity", file=sys.stderr)
                raise SystemExit(1)
            if path == "session" and method == "POST":
                self.headers["Cookie"] = str(r.getheader("Set-Cookie")).split(";")[0]
                self.headers["X-CSRF-Token"] = data["csrf"]
            data.pop("csrf", None)
        except HTTPException, OSError, ValueError:
            if key:
                print("Unknown outcome. Idempotency-Key", key, file=sys.stderr)
            raise
        else:
            return data
        finally:
            conn.close()

    def run(self, args: list[str]) -> None:
        """Translate command arguments into an API operation."""
        cmd = " ".join(args[:2])
        route = ROUTES[cmd]
        opts, positional = _arguments(args)
        route, q = _query(cmd, route, opts, positional)
        key = opts.pop("idempotency_key", None)
        body = _body(cmd, opts, positional, key)
        if (
            opts
            or route.count("{}") != len(positional)
            or any(x in (".", "..") for x in positional)
        ):
            raise ValueError
        path = route.format(*(quote(x, safe="") for x in positional))
        if q:
            path += "?" + urlencode(q)
        method = (
            "DELETE" if cmd == "auth logout" else "POST" if body is not None else "GET"
        )
        print(json.dumps(self.request(method, path, body, key)), flush=True)


def main() -> None:
    """Authenticate once and execute the requested commands."""
    args = sys.argv[1:]
    client = Client()
    if "--token-stdin" in args:
        args.remove("--token-stdin")
        login = {"token": sys.stdin.readline().strip()}
    else:
        login = {}
    session = client.request("POST", "session", login)
    if args[:2] == ["auth", "login"]:
        print(json.dumps(session), flush=True)
        for line in sys.stdin:
            command = json.loads(line)
            client.run(command)
            if command[:2] == ["auth", "logout"]:
                break
    else:
        client.run(args)


if __name__ == "__main__":
    try:
        main()
    except (
        HTTPException,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        StopIteration,
        IndexError,
    ):
        print("Check command arguments and API connection", file=sys.stderr)
        sys.exit(1)
