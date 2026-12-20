# SPDX-FileCopyrightText: Queuecumber contributors

"""Run the 002/003 rollout client against an isolated, authenticated API."""

import json
import os
import secrets
import socket
import subprocess
import sys
import time

import psycopg


def main() -> None:
    """Run the checks for this test environment."""
    dsn = os.environ["QUEUECUMBER_LISTEN_DSN"]
    permissions = ["workers.drain", "deployments.activate"]
    token = secrets.token_urlsafe(32)
    with psycopg.connect(dsn) as db:
        db.execute(
            "insert into queuecumber.grants values('rollout','local','cloud',"
            "'',%s,'{}') on conflict do nothing",
            (permissions,),
        )
        db.execute(
            "insert into queuecumber.login_codes(digest,subject) "
            "values(sha256(convert_to(%s,'UTF8')),'rollout')",
            (token,),
        )
    config = {"local": {"dsn_env": "QC_AUTH", "permissions": permissions}}
    args = sys.argv[1:3]
    opts = dict(zip(sys.argv[3::2], sys.argv[4::2], strict=True))
    args += [
        opts["--group"] if "--group" in opts else opts["--session"],
        "--cluster",
        "local",
        "--namespace",
        "cloud",
        "--expected-generation",
        opts["--generation"],
        "--reason",
        "rollout",
        "--idempotency-key",
        opts.get("--key", "drain-" + opts.get("--session", "")),
        "--token-stdin",
        "--json",
    ]
    if "--build" in opts:
        args += ["--build-id", opts["--build"]]
    p = subprocess.Popen(
        ["queuecumber", "ui"],
        env=os.environ | {"QUEUECUMBER_CLUSTERS": json.dumps(config), "QC_AUTH": dsn},
    )
    try:
        for _ in range(100):
            try:
                with socket.create_connection(("127.0.0.1", 8170), timeout=1):
                    break
            except OSError:
                time.sleep(0.03)
        output = json.loads(
            subprocess.check_output(
                ["queuecumber", *args],
                input=token + "\n",
                text=True,
            ),
        )
        print(json.dumps(output.get("generation", output.get("state"))))
    finally:
        p.terminate()
        p.wait(timeout=5)


if __name__ == "__main__":
    main()
