"""Measure commit to a rendered revision in isolated Chromium contexts."""

import hashlib
import json
import secrets
import select
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

from bench.load import clock, profile, quantiles, record, resources
from queuecumber import schema_id
from tests.release.lab import Lab, wait
from tests.support.postgres import call as apply
from tools.publish_ui import install


def panel(lab):
    dist = Path("ui/dist")
    root = (lab.path / "panel").resolve()
    digest = hashlib.sha256((dist / "bundle.json").read_bytes()).hexdigest()
    install(dist, root, digest)
    perms = ["clusters.read", "runs.read", "catalog.read"]
    lab.db.execute(
        "insert into grants values('viewer','demo','cloud','test',%s,'{}')", (perms,)
    )
    lab.env["QC_AUTH"] = lab.env["QUEUECUMBER_LISTEN_DSN"]
    lab.env["QUEUECUMBER_CLUSTERS"] = json.dumps(
        {"demo": dict(dsn_env="QC_AUTH", permissions=perms)}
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
        "QC_AUTH",
        "-e",
        "QUEUECUMBER_CLUSTERS",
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

    def ready():
        try:
            return urlopen(origin + "/ui-version", timeout=2).read().decode() == digest
        except OSError:
            return False

    wait(ready)


def observe(lab, n):
    run = lab.start("watch", workflow="cloud.observe.v1")
    wait(lambda: lab.one("select status from runs where run_id=%s", run) == "WAITING")
    codes = [secrets.token_urlsafe(32) for _ in range(n)]
    for code in codes:
        lab.db.execute(
            "insert into login_codes(digest,subject) values(sha256(convert_to(%s,'UTF8')),'viewer')",
            (code,),
        )
    proc = subprocess.Popen(
        ["node", "ui/tests/observe.mjs"],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=lab.env | dict(QC_RUN=run, QC_CODES=json.dumps(codes)),
    )

    def read():
        if not select.select([proc.stdout], [], [], 60)[0]:
            raise TimeoutError("Chromium")
        return proc.stdout.readline().strip()

    try:
        assert read() == "ready"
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
                    "select extract(epoch from pg_xact_commit_timestamp(xmin)) from history where run_id=%s and seq=%s",
                    run,
                    rev,
                )
            )
            print(rev, file=proc.stdin, flush=True)
            samples.extend(
                stamp + (offset - commit) * 1000 for stamp in json.loads(read())
            )
            time.sleep(0.2)
        assert len(samples) == n * 25
        record(
            lab,
            "visibility.jsonl",
            dict(
                observers=n,
                ms=quantiles(samples),
                clock_error_ms=uncertainty * 1000,
                samples=samples,
            ),
        )
        print(n, quantiles(samples), flush=True)
        apply(lab.db, "cancel", run=run, namespace="cloud", tenant="test")
        wait(lambda: lab.one("select closed_at from runs where run_id=%s", run))
        profile(lab, f"observers-{n}", 4, 80)
    finally:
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
