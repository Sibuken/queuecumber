# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure commit to a rendered revision in isolated Chromium contexts."""

import hashlib
import json
import secrets
import select
import subprocess
import time
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path

from bench.load import clock, profile, quantiles, record, resources
from queuecumber import schema_id
from tests.release.lab import Lab, wait
from tests.support.postgres import call as apply
from tools.publish_ui import install


def _version(port: int) -> str:
    with closing(HTTPConnection("localhost", port, timeout=2)) as conn:
        conn.request("GET", "/ui-version")
        with conn.getresponse() as response:
            return response.read().decode()


def panel(lab: Lab) -> None:
    """Measure an update reaching the management panel."""
    dist = Path("ui/dist")
    root = (lab.path / "panel").resolve()
    digest = hashlib.sha256((dist / "bundle.json").read_bytes()).hexdigest()
    install(dist, root, digest)
    perms = ["clusters.read", "runs.read", "catalog.read"]
    lab.env["QUEUECUMBER_API_KEYS"] = json.dumps(
        [
            {
                "name": "viewer",
                "key": secrets.token_urlsafe(32),
                "role": "read",
                "scopes": [{"cluster": "demo", "namespace": "cloud", "tenant": "test"}],
            },
        ],
    )
    lab.env["QUEUECUMBER_CLUSTERS"] = json.dumps(
        {"demo": {"dsn_env": "QUEUECUMBER_LISTEN_DSN", "permissions": perms}},
    )
    name = lab.name + "-ui"
    lab.cmd(
        "docker",
        "run",
        "-d",
        "--rm",
        "--network",
        lab.network,
        "--name",
        name,
        "-v",
        f"{root}:/panel:ro",
        "-p",
        "127.0.0.1::8180",
        "-e",
        "QUEUECUMBER_LISTEN_DSN",
        "-e",
        "QUEUECUMBER_CLUSTERS",
        "-e",
        "QUEUECUMBER_API_KEYS",
        "-e",
        "QUEUECUMBER_APP",
        "-e",
        "QUEUECUMBER_UI_DIR=/panel",
        lab.image,
        "python",
        "tests/observability/browser.py",
        "relay",
    )
    lab.callback(lab.cmd, "docker", "stop", "-t", "2", name, check=False)
    port = lab.cmd("docker", "port", name, "8180").split(":")[-1]
    origin = f"http://localhost:{port}"
    lab.env["QC_URL"] = origin
    lab.cmd(
        "docker",
        "exec",
        "-d",
        "-e",
        "QUEUECUMBER_ORIGIN=" + origin,
        name,
        "queuecumber",
        "ui",
    )

    def ready() -> bool:
        try:
            return _version(int(port)) == digest
        except OSError:
            return False

    wait(ready)


def observe(lab: Lab, n: int) -> None:
    """Measure commit visibility in isolated browser contexts."""
    run = lab.start("watch", workflow="cloud.observe.v1")
    wait(lambda: lab.one("select status from runs where run_id=%s", run) == "WAITING")
    codes = [json.loads(lab.env["QUEUECUMBER_API_KEYS"])[0]["key"]] * n
    proc = subprocess.Popen(
        ["node", "ui/tests/observe.mjs"],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=lab.env | {"QC_RUN": run, "QC_CODES": json.dumps(codes)},
    )

    def read() -> str:
        if proc.stdout is None or not select.select([proc.stdout], [], [], 60)[0]:
            msg = "Chromium"
            raise TimeoutError(msg)
        return proc.stdout.readline().strip()

    try:
        if read() != "ready":
            msg = "Observer failed to become ready"
            raise RuntimeError(msg)
        uncertainty, offset = clock(lab)
        samples = []
        for i in range(25):
            rev = apply(
                lab.db,
                "signal",
                namespace="cloud",
                tenant="test",
                run=run,
                id=str(i),
                schema=schema_id(str),
                value="signal",
            )
            commit = float(
                lab.one(
                    "select extract(epoch from pg_xact_commit_timestamp(xmin)) "
                    "from history where run_id=%s and seq=%s",
                    run,
                    rev,
                ),
            )
            print(rev, file=proc.stdin, flush=True)
            samples.extend(
                stamp + (offset - commit) * 1000 for stamp in json.loads(read())
            )
            time.sleep(0.2)
        if len(samples) != n * 25:
            msg = "Incomplete series of observer samples"
            raise RuntimeError(msg)
        record(
            lab,
            "visibility.jsonl",
            {
                "observers": n,
                "ms": quantiles(samples),
                "clock_error_ms": uncertainty * 1000,
                "samples": samples,
            },
        )
        print(n, quantiles(samples), flush=True)
        apply(lab.db, "cancel", run=run, namespace="cloud", tenant="test")
        wait(lambda: lab.one("select closed_at from runs where run_id=%s", run))
        profile(lab, f"observers-{n}", 4, 80)
    finally:
        if proc.stdin is not None:
            proc.stdin.close()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    with Lab() as lab:
        resources(lab)
        lab.up("a")
        lab.activate("a", 1)
        profile(lab, "observers-0", 4, 80)
        panel(lab)
        observe(lab, 1)
        observe(lab, 10)
