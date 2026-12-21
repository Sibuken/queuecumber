# SPDX-FileCopyrightText: Queuecumber contributors

"""Replay two fixed AC-706 profiles without calibration or a long soak."""

import argparse
import json
import os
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


def trial(replicas: int) -> None:
    """Use a fresh journal and equal retained history for every replica count."""
    with Lab() as lab:
        resources(lab)
        lab.up("a", n=replicas)
        lab.activate("a", 1)
        workers = lab.compose("a", "ps", "-q", "worker").split()
        if len(workers) != replicas:
            msg = "Unexpected replica count"
            raise ValueError(msg)
        stop = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            sampler = pool.submit(sample, lab, stop, workers)
            try:
                profile(lab, f"{replicas}-empty", 64, 3840)
                profile(lab, f"{replicas}-empty-burst", 128, 7680)
            finally:
                stop.set()
            sampler.result()
        # Include idle replicas in the distribution. A skewed notification
        # strategy can hide behind a healthy aggregate completion rate.
        counts = [
            row[0]
            for row in lab.db.execute(
                "select count(a.attempt_id) from worker_sessions w "
                "left join attempts a on a.session_id=w.id "
                "where w.build='a' group by w.id order by 1",
            )
        ]
        if len(counts) != replicas:
            msg = "Worker sessions changed during the measured trial"
            raise ValueError(msg)
        record(lab, "distribution.jsonl", {"attempts_per_worker": counts})
    missing = []
    summary = audit(lab.path, read_rows(lab.path, "profiles"), set(), missing)
    if missing:
        raise ValueError(missing)
    (lab.path / "reconciliation.txt").write_text(summary + "\n")


def main() -> None:
    """Compare two one-minute inputs at each requested replica count."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, nargs="+", default=[4])
    args = parser.parse_args()
    if min(args.workers) < 1:
        parser.error("Use positive replica counts")
    if len(args.workers) > 1 and os.environ.get("QC_LAB_DIR"):
        parser.error("Unset QC_LAB_DIR to give each replica count a fresh report")
    for replicas in args.workers:
        trial(replicas)


if __name__ == "__main__":
    main()
