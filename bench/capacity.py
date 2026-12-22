# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure release worker capacity with bounded demand on a disposable journal."""

import argparse
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Literal

from bench.load import record, resources
from tests.release.lab import Lab

type Profile = Literal["empty", "io", "preloaded"]

TIMEOUT = 90
GROUP = 8
SUBMIT = """
select queuecumber.apply('start',jsonb_build_object(
    'namespace','cloud','tenant',%s::text,'workflow',%s::text,
    'run',gen_random_uuid(),'key',gen_random_uuid(),'input',%s::text))
from generate_series(1,%s)
"""
STATEMENTS = """
select left(regexp_replace(query,'[[:space:]]+',' ','g'),200),
       calls,rows,round(total_exec_time::numeric,2)::float,shared_blks_hit
from public.pg_stat_statements where not toplevel
order by total_exec_time desc
"""


class CapacityLab(Lab):
    """Enable nested SQL counters only in the private benchmark instance."""

    def postgres_settings(self) -> tuple[str, ...]:
        """Collect statement times inside PL/pgSQL functions."""
        return (
            "-c",
            "shared_preload_libraries=pg_stat_statements",
            "-c",
            "pg_stat_statements.track=all",
        )

    def setup(self) -> None:
        """Use the production binary for every worker."""
        super().setup()
        self.db.execute("create extension pg_stat_statements with schema public")
        self.image = self.name + ":release"
        self.cmd(
            "docker",
            "build",
            "--target",
            "runtime",
            "-t",
            self.image,
            ".",
            timeout=600,
        )
        self.callback(self.cmd, "docker", "image", "rm", self.image, check=False)
        self.env["QC_IMAGE"] = self.image


def process_cpu(worker: str, lines: list[str]) -> dict[str, float]:
    """Read supervisor and executor CPU, excluding Compose health probes."""
    processes = {}
    for line in lines:
        identity, _, rest = line.rpartition(")")
        pid, _, name = identity.partition(" (")
        if name in {"queuecumber", "python"}:
            processes[pid] = name, rest.split()
    supervisors = [pid for pid, (name, _) in processes.items() if name == "queuecumber"]
    if len(supervisors) != 1:
        msg = "Expected exactly one supervisor per container"
        raise ValueError(msg)
    counters = {}
    for pid, (name, fields) in processes.items():
        if name == "python" and fields[1] != supervisors[0]:
            continue
        # stat fields 14 and 15 count user and system ticks (100 Hz on
        # Linux ARM64 and x86_64). Include start time to detect PID reuse.
        component = "rust" if name == "queuecumber" else "python"
        key = f"{component}/{worker}/{pid}/{fields[19]}"
        counters[key] = (int(fields[11]) + int(fields[12])) / 100
    if len(counters) == 1:
        msg = "Missing executor CPU counters"
        raise ValueError(msg)
    return counters


def cpu_costs(
    before: dict[str, float],
    after: dict[str, float],
    count: int,
) -> dict[str, float | None]:
    """Validate process continuity and report database CPU when available."""
    if before.keys() - {"postgres"} != after.keys() - {"postgres"}:
        msg = "Process set changed during profile"
        raise ValueError(msg)
    costs = {"postgres": 0.0, "rust": 0.0, "python": 0.0}
    for key, value in before.items():
        if key not in after:
            continue
        if after[key] < value:
            msg = "CPU counter decreased during profile"
            raise ValueError(msg)
        costs[key.partition("/")[0]] += (after[key] - value) * 1000 / count
    result: dict[str, float | None] = {k: round(v, 3) for k, v in costs.items()}
    if "postgres" not in before or "postgres" not in after:
        result["postgres"] = None
    return result


def cgroup_cpu_usec(lab: Lab, container: str) -> int | None:
    """Read cumulative cgroup v2 CPU time, if supported by the guest."""
    stats = lab.cmd(
        "docker",
        "exec",
        container,
        "cat",
        "/sys/fs/cgroup/cpu.stat",
        check=False,
    )
    for line in stats.splitlines():
        key, _, value = line.partition(" ")
        if key == "usage_usec" and value.isdigit():
            return int(value)
    return None


def cpu(lab: Lab, workers: list[str]) -> dict[str, float]:
    """Read cumulative process and database CPU seconds from the Linux guest."""

    def sample(worker: str) -> dict[str, float]:
        lines = lab.cmd(
            "docker",
            "exec",
            worker,
            "sh",
            "-c",
            "cat /proc/[0-9]*/stat",
        ).splitlines()
        return process_cpu(worker, lines)

    with ThreadPoolExecutor(max_workers=8) as pool:
        counters = {k: v for row in pool.map(sample, workers) for k, v in row.items()}
    postgres = cgroup_cpu_usec(lab, lab.name)
    if postgres is not None:
        counters["postgres"] = postgres / 1e6
    return counters


def drive(
    lab: Lab,
    label: str,
    window: int,
    count: int,
    *,
    name: Profile,
) -> float:
    """Refill a fixed window and time through final drain."""
    group = window if name == "preloaded" else GROUP
    workflow, value = (
        ("cloud.release.v1", "io") if name == "io" else ("cloud.empty.v1", "x" * 1022)
    )
    if group <= 0 or window < group or count % group:
        msg = "Use complete submission groups and allow at least one group in flight"
        raise ValueError(msg)
    sent = 0
    outstanding = []
    start = time.monotonic()
    while time.monotonic() - start < TIMEOUT:
        active = lab.one("select count(*) from runs where closed_at is null")
        if sent == count and not active:
            elapsed = time.monotonic() - start
            record(lab, "refills.jsonl", {"profile": label, "open_before": outstanding})
            return elapsed
        if sent < count and active + group <= window:
            lab.db.execute(SUBMIT, (label, workflow, value, group))
            outstanding.append(active)
            sent += group
        else:
            time.sleep(0.002)
    raise TimeoutError(label)


def drain_rates(lab: Lab, label: str, window: int, count: int) -> dict:
    """Time each committed group through the last terminal transaction."""
    rows = lab.db.execute(
        """
        select count(*), count(pg_xact_commit_timestamp(r.xmin)),
            extract(epoch from max(pg_xact_commit_timestamp(r.xmin))
                - pg_xact_commit_timestamp(h.xmin))::float as elapsed
        from runs r join history h using(run_id)
        where r.tenant=%s and h.seq=1
        group by h.xmin order by pg_xact_commit_timestamp(h.xmin)
        """,
        (label,),
    ).fetchall()
    if len(rows) * window != count or any(
        n != window or closed != window or not elapsed or elapsed <= 0
        for n, closed, elapsed in rows
    ):
        msg = "Incomplete commit timestamp series"
        raise ValueError(msg)
    durations = [row[2] for row in rows]
    return {
        "drain_seconds": durations,
        "drain_runs_s": round(count / sum(durations), 2),
    }


def peak_slots(lab: Lab, label: str, pools: dict[str, int]) -> dict[str, int]:
    """Reconstruct overlapping leases per worker and pool from journal times."""
    rows = lab.db.execute(
        """
        with occupancy as (
            select c.pool, sum(change) over (
                partition by a.session_id, c.pool order by at_time, change
            ) busy
            from attempts a join runs r using(run_id)
            join commands c on c.command_id=a.command_id
            cross join lateral (values (a.began_at, 1), (a.ended_at, -1))
                as e(at_time, change)
            where r.tenant=%s
        )
        select pool, max(busy) from occupancy group by pool
        """,
        (label,),
    )
    peaks = dict(rows.fetchall())
    if not peaks or any(n > pools[pool] for pool, n in peaks.items()):
        msg = f"Invalid executor occupancy in {label}"
        raise ValueError(msg)
    return peaks


def measure(
    lab: Lab,
    workers: list[str],
    window: int,
    count: int,
    *,
    name: Profile,
) -> None:
    """Check all terminal states before publishing throughput and SQL counters."""
    label = f"{name}-{window}"
    before = cpu(lab, workers)
    lab.one("select public.pg_stat_statements_reset()")
    elapsed = drive(lab, label, window, count, name=name)
    statements = lab.db.execute(STATEMENTS).fetchall()
    after = cpu(lab, workers)
    succeeded = lab.one(
        "select count(*) from runs where tenant=%s and status='SUCCEEDED'",
        label,
    )
    distribution = [
        row[0]
        for row in lab.db.execute(
            """
            select count(a.attempt_id) from worker_sessions w left join
            (attempts a join runs r using(run_id)) on a.session_id=w.id
                and r.tenant=%s and a.state='DONE'
            group by w.id order by 1
            """,
            (label,),
        )
    ]
    if (
        succeeded != count
        or len(distribution) != len(workers)
        or sum(distribution) != count * (3 if name == "io" else 1)
        or lab.one("select count(*) from attempts where state <> 'DONE'")
    ):
        msg = f"Incomplete profile {label}"
        raise ValueError(msg)
    pools = json.loads(lab.env["QUEUECUMBER_POOLS"])
    record(lab, label + ".json", statements)
    record(
        lab,
        "capacity.jsonl",
        {
            "workers": len(workers),
            "workflow_slots": pools["workflow"],
            "peak_slots_per_worker": peak_slots(lab, label, pools),
            "profile": label,
            "runs": count,
            "seconds": elapsed,
            "runs_s": round(count / elapsed, 2),
            "cpu_ms_per_run": cpu_costs(before, after, count),
            "attempts_per_worker": distribution,
            **(drain_rates(lab, label, window, count) if name == "preloaded" else {}),
        },
    )


def trial(replicas: int, workflow_slots: int) -> None:
    """Compare short workflows with and without a 100 ms external wait."""
    with CapacityLab() as lab:
        pools = json.loads(lab.env["QUEUECUMBER_POOLS"])
        pools["workflow"] = workflow_slots
        lab.env["QUEUECUMBER_POOLS"] = json.dumps(pools)
        resources(lab)
        lab.up("a", n=replicas)
        lab.activate("a", 1)
        workers = lab.compose("a", "ps", "-q", "worker").split()
        if len(workers) != replicas:
            msg = "Unexpected replica count"
            raise ValueError(msg)
        drive(lab, "warm", 32, 64, name="empty")
        drive(lab, "warm-io", 32, 32, name="io")
        measure(lab, workers, 32, 1024, name="empty")
        measure(lab, workers, 128, 1024, name="empty")
        measure(lab, workers, 64, 512, name="io")
        measure(lab, workers, 256, 2048, name="preloaded")


def main() -> None:
    """Run each replica count on a new journal."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, nargs="+", default=[4, 8])
    parser.add_argument("--workflow-slots", type=int, choices=range(1, 17), default=1)
    args = parser.parse_args()
    if min(args.workers) < 1 or (
        len(args.workers) > 1 and os.environ.get("QC_LAB_DIR")
    ):
        parser.error("Use positive replica counts and a separate report per trial")
    for replicas in args.workers:
        trial(replicas, args.workflow_slots)


if __name__ == "__main__":
    main()
