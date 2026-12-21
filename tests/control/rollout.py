# SPDX-FileCopyrightText: Queuecumber contributors

"""Run the 002/003 rollout client against an isolated, authenticated API."""

import json
import os
import secrets
import socket
import subprocess
import sys
import time


def main() -> None:
    """Run the checks for this test environment."""
    permissions = ["workers.drain", "deployments.activate"]
    token = secrets.token_urlsafe(32)
    access = [
        {
            "name": "rollout",
            "role": "operator",
            "key": token,
            "scopes": [{"cluster": "local", "namespace": "cloud", "tenant": ""}],
        },
    ]
    config = {
        "local": {"dsn_env": "QUEUECUMBER_LISTEN_DSN", "permissions": permissions},
    }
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
        env=os.environ
        | {
            "QUEUECUMBER_CLUSTERS": json.dumps(config),
            "QUEUECUMBER_API_KEYS": json.dumps(access),
        },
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
