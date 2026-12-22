# SPDX-FileCopyrightText: Queuecumber contributors

"""Compare release images with fixed slot counts, heavy imports and identical loads."""

import argparse
import json
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from statistics import median
from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb

from bench.memory_load import LoadCase, MemLab, _run
from tests.release.lab import wait

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

LIMITS = ("--cpus=4", "--memory=3g")
DEDICATED = {"workflow": 4, "async_io": {"processes": 2, "slots": 4}, "blocking_io": 8}
SHARED = {
    "shared": {"processes": 1, "pools": {"workflow": 4, "async_io": 8}},
    "blocking_io": 8,
}
BALANCED = {
    "shared": {"processes": 2, "pools": {"workflow": 2, "async_io": 4}},
    "blocking_io": 8,
}
JOB = {"delay_ms": 10, "churn_kb": 0, "survivors": 0, "payload": "ord-12345"}
CASES = (
    (LoadCase("mixed", "memload.wf_mixed.v1", JOB, 64, 1024, 16), 5),
    (LoadCase("empty", "memload.empty.v1", "ok", 64, 1536, 16), 1),
    (LoadCase("cpu", "memload.wf_cpu.v1", {"repeats": 1}, 64, 512, 16), 3),
    (
        LoadCase(
            "large",
            "memload.wf_mixed.v1",
            JOB | {"payload": "a" * 16384},
            64,
            512,
            16,
        ),
        5,
    ),
)
# Keep several large inputs in flight long enough for the memory sampler.
PAIRED_CASES = (
    *CASES,
    (
        LoadCase(
            "payload",
            "memload.wf_async.v1",
            JOB | {"delay_ms": 350, "payload": "x" * (512 * 1024)},
            32,
            64,
            8,
        ),
        3,
    ),
)
METRICS = ("runs_s", "p95_ms", "pss_mib", "worker_ms", "pg_ms")


@dataclass(frozen=True)
class Layout:
    """Pool setting and expected executor count under the trial limits."""

    name: str
    image: str
    pools: dict | str | None
    processes: int
    capacity: dict[str, int] | None = None


@contextmanager
def _probe(worker: str, expected: int) -> Iterator[Callable[[], dict]]:
    source = Path(__file__).with_name("memory_probe.py").read_text()
    args = ["docker", "exec", "-i", worker, "python", "-S", "-u", "-c", source]
    with subprocess.Popen(  # noqa: S603 - Fixed probe and generated worker name.
        args,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        assert proc.stdin  # noqa: S101 - PIPE
        assert proc.stdout  # noqa: S101 - PIPE
        writer, reader = proc.stdin, proc.stdout

        def sample() -> dict:
            writer.write("sample\n")
            writer.flush()
            data = json.loads(reader.readline())
            processes = data["processes"]
            names = [p[0] for p in processes.values()]
            if len(names) != expected + 1 or names.count("queuecumber") != 1:
                msg = f"Unexpected worker processes {names}"
                raise RuntimeError(msg)
            rust = next(p for p in processes.values() if p[0] == "queuecumber")
            return {
                "pids": sorted(processes),
                "rust_ms": rust[1] * 1000 / data["hz"],
                "rust_pss_mib": rust[2] / 1024,
                "cpu_ms": sum(p[1] for p in processes.values()) * 1000 / data["hz"],
                "pss_mib": sum(p[2] for p in processes.values()) / 1024,
            }

        try:
            yield sample
        finally:
            writer.close()


def _pg_ms(lab: MemLab) -> float:
    cpu = _run("docker", "exec", lab.name, "cat", "/sys/fs/cgroup/cpu.stat")
    return int(dict(line.split() for line in cpu.splitlines())["usage_usec"]) / 1000


def _measure(
    lab: MemLab,
    case: LoadCase,
    attempts: int,
    sample: Callable[[], dict],
) -> dict:
    assert lab.db  # noqa: S101 - Open lab.
    tenant = case.label
    lab.drive_window("warm", "warm" + tenant, replace(case, count=16, window=16))
    stop = threading.Event()
    # Each trial owns its entire disposable PostgreSQL instance.
    lab.db.execute("select public.pg_stat_statements_reset()")
    pg_start = _pg_ms(lab)
    points = [sample()]

    def collect() -> None:
        while not stop.wait(0.15):
            points.append(sample())

    with ThreadPoolExecutor(max_workers=1) as pool:
        monitor = pool.submit(collect)
        try:
            elapsed = lab.drive_window("measure", tenant, case)
        finally:
            stop.set()
        monitor.result()
    points.append(sample())
    pg_end = _pg_ms(lab)
    if any(p["pids"] != points[0]["pids"] for p in points) or len(points) < elapsed * 2:
        msg = "Executor restart or missing memory samples"
        raise RuntimeError(msg)
    # Top-level worker calls only. Nested SQL time overlaps its parent.
    sql = lab.db.execute(
        """
        select query, calls, total_exec_time, rows from public.pg_stat_statements
        where toplevel and userid='runner'::regrole
        order by total_exec_time desc limit 10""",
    ).fetchall()
    row = lab.db.execute(
        """
        select count(*), count(*) filter (where status='SUCCEEDED'),
               percentile_cont(0.95) within group (
                   order by extract(epoch from (closed_at-eligible_at))*1000),
               percentile_cont(0.99) within group (
                   order by extract(epoch from (closed_at-eligible_at))*1000)
        from runs where tenant=%s""",
        (tenant,),
    ).fetchone()
    states = lab.db.execute(
        """
        select done, steps, count(*) from (
            select run_id, bool_and(state='DONE') as done,
                   array_agg(step_id order by step_id) as steps
              from attempts join runs using(run_id)
             where tenant=%s group by run_id
        ) per_run group by done, steps""",
        (tenant,),
    ).fetchall()
    # Each sequential activity needs an activation before and after the call.
    # A duplicate in one run must never compensate for a missing step in another.
    activities = attempts // 2
    steps = [""] * (activities + 1) + [f"s{i + 1}" for i in range(activities)]
    if (
        not row
        or row[:2] != (case.count, case.count)
        or states != [(True, steps, case.count)]
    ):
        msg = f"Unexpected runs or attempts {row}, {states}"
        raise RuntimeError(msg)
    # Give the independent 150 ms log flusher two cycles outside the timed window.
    time.sleep(0.35)
    logged = lab.db.execute(
        """
        select count(*), count(*) filter (where incomplete),
               coalesce(sum(jsonb_array_length(entries)), 0)
          from log_buffers join attempts using (attempt_id) join runs using (run_id)
         where tenant=%s""",
        (tenant,),
    ).fetchone()
    if not logged or not logged[0]:
        msg = "Missing worker logs"
        raise RuntimeError(msg)
    return {
        "case": tenant,
        "logged_attempts": logged[0],
        "incomplete_logs": logged[1],
        "log_entries": logged[2],
        "runs": case.count,
        "attempts": attempts * case.count,
        "window": case.window,
        "group": case.group,
        "seconds": elapsed,
        "runs_s": case.count / elapsed,
        "p95_ms": row[2],
        "p99_ms": row[3],
        "rust_ms": (points[-1]["rust_ms"] - points[0]["rust_ms"]) / case.count,
        "worker_sql": sql,
        "rust_pss_mib": max(p["rust_pss_mib"] for p in points),
        "pss_mib": max(p["pss_mib"] for p in points),
        "worker_ms": (points[-1]["cpu_ms"] - points[0]["cpu_ms"]) / case.count,
        "pg_ms": (pg_end - pg_start) / case.count,
        "samples": points,
    }


def _trial(
    layout: Layout,
    cases: tuple[tuple[LoadCase, int], ...] = CASES,
) -> Iterator[dict]:
    with ExitStack() as stack:
        lab = MemLab(layout.image, build_image=False, limits=LIMITS)
        stack.callback(lab.__exit__)
        lab.__enter__()
        db = lab.db
        assert db  # noqa: S101 - Open lab.
        worker = lab.name + "work"
        env = {
            "QUEUECUMBER_BUILD": "b1",
            "QUEUECUMBER_APP": "examples.lab.memload:app",
            "QUEUECUMBER_DSN": lab.worker_dsn,
            "QUEUECUMBER_LISTEN_DSN": lab.worker_dsn,
            "QUEUECUMBER_HTTP": "0.0.0.0:8080",
            "MEMLOAD_HEAVY": "1",
        }
        if layout.pools is not None:
            env["QUEUECUMBER_POOLS"] = (
                layout.pools
                if isinstance(layout.pools, str)
                else json.dumps(layout.pools)
            )
        _run(
            "docker",
            "run",
            "--rm",
            "--init",
            "-d",
            *LIMITS,
            "--read-only",
            "--tmpfs",
            "/tmp",  # noqa: S108 - Disposable container tmpfs.
            "--network",
            lab.network,
            "--name",
            worker,
            *(arg for key in env for arg in ("-e", key)),
            layout.image,
            env=lab.env | env,
        )
        stack.callback(_run, "docker", "stop", "-t", "8", worker, check=False)
        (capacity,) = wait(
            lambda: db.execute(
                "select slots from worker_sessions where ready "
                "and mode='SERVING' and expires_at>now()",
            ).fetchone(),
            seconds=45,
        )
        if layout.capacity is not None and capacity != layout.capacity:
            msg = f"Expected {layout.capacity}, worker advertised {capacity}"
            raise RuntimeError(msg)
        db.execute(
            "select runtime('activate', %s)",
            (
                Jsonb(
                    {
                        "group": "cloud",
                        "build": "b1",
                        "generation": 1,
                        "key": "activate-b1-1",
                    },
                ),
            ),
        ).fetchone()
        with _probe(worker, layout.processes) as sample:
            idle = sample()
            for case, attempts in cases:
                row = _measure(lab, case, attempts, sample)
                if row["samples"][0]["pids"] != idle["pids"]:
                    msg = "Executor restart between measurements"
                    raise RuntimeError(msg)
                yield row | {"idle_mib": idle["pss_mib"], "capacity": capacity}


def missed_targets(
    baseline: dict[str, float],
    candidate: dict[str, float],
) -> list[str]:
    """Compare unrounded medians against the paired resource and latency targets."""
    limits = {
        "pss_mib": 0.90,
        "worker_ms": 0.90,
        "pg_ms": 0.95,
        "p95_ms": 1.0,
        "p99_ms": 1.0,
    }
    missed = [k for k, ratio in limits.items() if candidate[k] > baseline[k] * ratio]
    if candidate["runs_s"] < baseline["runs_s"]:
        missed.append("runs_s")
    return missed


def main() -> None:
    """Rotate layout order, save raw samples and print median metrics."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--candidate", required=True)
    experiment = parser.add_mutually_exclusive_group(required=True)
    experiment.add_argument("--control", help="Run the full matrix with an upb image")
    experiment.add_argument(
        "--balanced",
        action="store_true",
        help="Compare two shared event loops against fresh baseline trials",
    )
    experiment.add_argument(
        "--automatic",
        action="store_true",
        help="Compare the old and new defaults with the previous auto policy",
    )
    experiment.add_argument(
        "--paired",
        action="store_true",
        help="Compare two releases with the same automatic pool sizes",
    )
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    layouts = [Layout("master", args.baseline, DEDICATED, 14)]
    if args.paired:
        capacity = {"workflow": 2, "async_io": 8, "blocking_io": 4}
        layouts = [
            Layout("baseline", args.baseline, None, 4, capacity),
            Layout("candidate", args.candidate, None, 4, capacity),
        ]
    elif args.automatic:
        layouts = [
            Layout(
                "old-default",
                args.baseline,
                None,
                3,
                {"workflow": 1, "async_io": 1, "blocking_io": 1},
            ),
            Layout(
                "old-auto",
                args.baseline,
                "auto",
                7,
                {"workflow": 1, "async_io": 8, "blocking_io": 2},
            ),
            Layout(
                "default",
                args.candidate,
                None,
                4,
                {"workflow": 2, "async_io": 8, "blocking_io": 4},
            ),
        ]
    elif args.balanced:
        layouts.append(Layout("balanced", args.candidate, BALANCED, 10))
    else:
        layouts.extend(
            [
                Layout("dedicated", args.candidate, DEDICATED, 14),
                Layout("shared", args.candidate, SHARED, 9),
                Layout("upb", args.control, SHARED, 9),
            ],
        )
    cases = PAIRED_CASES if args.paired else CASES
    metrics = (*METRICS, "p99_ms", "rust_ms") if args.paired else METRICS
    rows = []
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open("x") as output:
        for index in range(args.rounds):
            offset = index % len(layouts)
            for layout in layouts[offset:] + layouts[:offset]:
                print(index + 1, layout.name, flush=True)
                for data in _trial(layout, cases):
                    row = data | {
                        "round": index + 1,
                        "layout": layout.name,
                        "image": layout.image,
                        "pools": layout.pools,
                    }
                    rows.append(row)
                    print(json.dumps(row), file=output, flush=True)
                    print(
                        row["case"],
                        *(f"{key}={row[key]:.2f}" for key in metrics),
                        flush=True,
                    )
    _summary(rows, layouts, metrics, paired=args.paired)


def _summary(
    rows: list[dict],
    layouts: list[Layout],
    metrics: tuple[str, ...],
    *,
    paired: bool,
) -> None:
    print("Medians", *metrics)
    for case, _ in PAIRED_CASES if paired else CASES:
        medians = {}
        for layout in layouts:
            group = [
                r
                for r in rows
                if r["case"] == case.label and r["layout"] == layout.name
            ]
            values = {k: median(r[k] for r in group) for k in metrics}
            medians[layout.name] = values
            print(case.label, layout.name, *(round(v, 2) for v in values.values()))
        if paired:
            missed = missed_targets(medians["baseline"], medians["candidate"])
            print(case.label, "missed targets", ", ".join(missed) or "none")


if __name__ == "__main__":
    main()
