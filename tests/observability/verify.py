# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise the production UI bundle against isolated Axum and PostgreSQL."""

import hashlib
import json
import os
import secrets
import time
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path

from tests.support.compose import command, compose, dc, project, reports, test
from tools.publish_ui import install

panel = (reports / "panel").resolve()
panel.mkdir()
os.environ.update(
    QC_PANEL=str(panel),
    QC_REPORT=str(reports.resolve()),
    QC_PROJECT=project,
)
compose.extend(["-f", "compose.yaml", "-f", "tests/observability/stack.yaml"])
print(reports, flush=True)


def _version(port: int) -> str:
    with closing(HTTPConnection("localhost", port, timeout=2)) as conn:
        conn.request("GET", "/ui-version")
        with conn.getresponse() as response:
            return response.read().decode()


def browser() -> None:
    """Run the browser checks against the test gateway."""
    for tool in ("node", "npm"):
        command(tool, "--version")
    command("npm", "--prefix", "ui", "ci", timeout=300)
    # npm ci can leave the OpenAPI workspace with an invalid TypeScript peer.
    command("npm", "--prefix", "ui", "ls", "typescript", "--all")
    command("npm", "--prefix", "ui", "audit", "--audit-level=critical")
    for action in ("types", "check", "test", "build"):
        command("npm", "--prefix", "ui", "run", action)
    source = Path("ui/dist")
    bundle = source / "bundle.json"
    initial = hashlib.sha256(bundle.read_bytes()).hexdigest()
    install(source, panel, initial)
    os.environ["QC_RELEASE"] = initial
    port = dc("port", "test", "8180").split(":")[-1]
    origin = "http://localhost:" + port
    os.environ["QC_URL"] = origin
    keys = []
    for browser in ("chromium", "firefox"):
        key = secrets.token_urlsafe(32)
        os.environ["QC_" + browser] = key
        keys.append(
            {
                "name": browser,
                "key": key,
                "role": "operator",
                "scopes": [
                    {"cluster": cluster, "namespace": "cloud", "tenant": tenant}
                    for cluster, tenant in [
                        ("demo", ""),
                        ("demo", browser),
                        ("offline", browser),
                    ]
                ],
                "workflows": ["cloud.prepare_snapshot.v1"],
            },
        )
    os.environ["QC_READER"] = secrets.token_urlsafe(32)
    keys.append(
        {
            "name": "reader",
            "key": os.environ["QC_READER"],
            "role": "read",
            "scopes": [{"cluster": "demo", "namespace": "cloud", "tenant": "shop"}],
            "workflows": [],
        },
    )
    os.environ["QUEUECUMBER_API_KEYS"] = json.dumps(keys)
    dc("exec", "-T", "test", "python", "tests/observability/browser.py", "seed")
    permissions = sorted(
        set(
            __import__("re").findall(
                "x-permission: ([a-z.]+)",
                Path("contracts/openapi.yaml").read_text(),
            ),
        )
        | {"traces.read"},
    )
    config = json.dumps(
        {
            "demo": {"dsn_env": "QUEUECUMBER_LISTEN_DSN", "permissions": permissions},
            "offline": {"dsn_env": "QC_OFFLINE", "permissions": permissions},
        },
    )
    dc(
        "exec",
        "-d",
        "-e",
        "QUEUECUMBER_API_KEYS",
        "-e",
        "QUEUECUMBER_ORIGIN=" + origin,
        "-e",
        "QC_OFFLINE=postgresql://qc@127.0.0.1:1/qc",
        "-e",
        "QUEUECUMBER_CLUSTERS=" + config,
        "test",
        "queuecumber",
        "ui",
    )
    dc("exec", "-d", "test", "python", "tests/observability/browser.py", "relay")
    for _ in range(100):
        try:
            if _version(int(port)) == initial:
                break
        except OSError:
            time.sleep(0.1)
    else:
        msg = "UI not ready"
        raise RuntimeError(msg)
    dc("exec", "-d", "test", "queuecumber", "worker", "start")
    print(command("npm", "--prefix", "ui", "run", "e2e", timeout=200))
    test("python", "tests/observability/browser.py", "verify")


try:
    dc("build", "test", timeout=900)
    dc("up", "-d", "--wait", "--no-build", "db", "test", "pool", "cloud")
    dc("exec", "-T", "db", "postgres", "--version")
    test("python", "--version")
    test("queuecumber", "db", "migrate")
    test("pyrefly", "check")
    print(
        test(
            "pytest",
            "-p",
            "no:cacheprovider",
            "-v",
            "--tb=short",
            "tests/observability",
            "--junitxml=/tmp/results.xml",
        ),
    )
    browser()
finally:
    dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
    (reports / "compose.log").write_text(dc("logs", check=False))
    dc("down", "-v", "--remove-orphans")
    command("docker", "image", "rm", project + "-runtime", check=False)
