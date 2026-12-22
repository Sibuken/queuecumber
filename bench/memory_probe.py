# SPDX-FileCopyrightText: Queuecumber contributors

"""Sample worker processes inside the container, including on Docker Desktop."""

import json
import os
import sys
from pathlib import Path


def snapshot() -> dict:
    """Return PSS in KiB and combined user and system ticks, excluding this probe."""
    processes = {}
    for path in Path("/proc").iterdir():
        if not path.name.isdecimal() or int(path.name) == os.getpid():
            continue
        try:
            stats = (path / "stat").read_text().split()
            name = stats[1].strip("()")
            if name != "queuecumber" and not name.startswith("python"):
                continue
            lines = (path / "smaps_rollup").read_text().splitlines()
            pss = next(
                int(line.split()[1]) for line in lines if line.startswith("Pss:")
            )
            processes[path.name] = (name, int(stats[13]) + int(stats[14]), pss)
        except FileNotFoundError, ProcessLookupError:
            continue
    return {"hz": os.sysconf("SC_CLK_TCK"), "processes": processes}


if __name__ == "__main__":
    for _ in sys.stdin:
        print(json.dumps(snapshot()), flush=True)  # noqa: T201
