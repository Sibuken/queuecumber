# SPDX-FileCopyrightText: Queuecumber contributors

"""Sample worker processes inside the container, including on Docker Desktop."""

import json
import os
import sys
from http import HTTPStatus
from http.client import HTTPConnection
from pathlib import Path


def snapshot(*, subscriptions: bool = False) -> dict:
    """Collect CPU ticks and memory in KiB, excluding the probe itself."""
    hz = os.sysconf("SC_CLK_TCK")
    processes = {}
    readers = []
    for path in Path("/proc").iterdir():
        if not path.name.isdecimal() or int(path.name) == os.getpid():
            continue
        try:
            stats = (path / "stat").read_text().split()
            name = stats[1].strip("()")
            if name != "queuecumber" and not name.startswith("python"):
                continue
            ticks = int(stats[13]) + int(stats[14])
            memory = {
                line.split()[0].rstrip(":"): int(line.split()[1])
                for line in (path / "smaps_rollup").read_text().splitlines()
                if line.startswith(("Pss:", "Rss:"))
            }
            if subscriptions:
                readers.append(
                    {
                        "kind": "rust" if name == "queuecumber" else "python",
                        "pid": int(path.name),
                        "cpu": ticks / hz,
                        "fds": len(list((path / "fd").iterdir())),
                        **memory,
                    },
                )
            else:
                processes[path.name] = (name, ticks, memory["Pss"])
        except FileNotFoundError, ProcessLookupError:
            continue
    if not subscriptions:
        return {"hz": hz, "processes": processes}

    cgroup = Path("/sys/fs/cgroup")
    conn = HTTPConnection("127.0.0.1", 8080, timeout=3)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        if response.status != HTTPStatus.OK:
            msg = f"Worker metrics returned HTTP {response.status}"
            raise RuntimeError(msg)
        metrics = response.read().decode().splitlines()
    finally:
        conn.close()
    return {
        "processes": readers,
        "peak_bytes": int((cgroup / "memory.peak").read_text()),
        "memory_bytes": int((cgroup / "memory.current").read_text()),
        "metrics": [
            line
            for line in metrics
            if line.startswith(
                (
                    "queuecumber_subscription_",
                    'queuecumber_postgres_pool_wait_seconds_bucket{pool="subscription_',
                ),
            )
        ],
    }


if __name__ == "__main__":
    if sys.argv[1:] == ["--subscriptions"]:
        print(json.dumps(snapshot(subscriptions=True)))  # noqa: T201
    else:
        for _ in sys.stdin:
            print(json.dumps(snapshot()), flush=True)  # noqa: T201
