# SPDX-FileCopyrightText: Queuecumber contributors

"""Replay two fixed AC-706 profiles without calibration or a long soak."""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from bench.audit import audit, read_rows
from bench.load import profile, record, resources
from bench.pg_stats import SNAPSHOT
from tests.release.lab import Lab


def sample(lab: Lab, stop: Event, workers: list[str]) -> None:
    """Collect container CPU and PostgreSQL counters off the submission loop."""
    with lab.connection() as db:
        while not stop.is_set():
            stats = lab.cmd(
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{json .}}",
                lab.name,
                *workers,
                timeout=15,
            )
            usage = {
                row["Name"]: float(row["CPUPerc"].removesuffix("%"))
                for row in map(json.loads, stats.splitlines())
            }
            if lab.name not in usage or len(usage) != len(workers) + 1:
                msg = "Missing CPU sample for a lab container"
                raise ValueError(msg)
            database = usage.pop(lab.name)
            record(
                lab,
                "scheduler-load.jsonl",
                {
                    "at": time.time(),
                    "database_cpu_pct": database,
                    "worker_cpu_pct": sum(usage.values()),
                    "postgres": db.execute(SNAPSHOT).fetchone()[0],
                },
            )
            stop.wait(8)


def main() -> None:
    """Check throughput, drain time and the database snapshot for both rates."""
    with Lab() as lab:
        resources(lab)
        lab.up("a", n=4)
        lab.activate("a", 1)
        workers = lab.compose("a", "ps", "-q", "worker").split()
        stop = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            sampler = pool.submit(sample, lab, stop, workers)
            try:
                profile(lab, "4-empty", 64, 3840)
                profile(lab, "4-empty-burst", 128, 7680)
            finally:
                stop.set()
            sampler.result()
    missing = []
    summary = audit(lab.path, read_rows(lab.path, "profiles"), set(), missing)
    if missing:
        raise ValueError(missing)
    (lab.path / "reconciliation.txt").write_text(summary + "\n")


if __name__ == "__main__":
    main()
