# SPDX-FileCopyrightText: Queuecumber contributors

"""End-to-end PostgreSQL + container memory and saturation benchmark."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import secrets
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Self
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from bench.capacity import cpu_costs
from tests.release.lab import POSTGRES_IMAGE, wait

DEPLOYMENT_COMPOSE = Path("examples/deployment/compose/compose.yaml").resolve()
SUBMIT_SQL = """
select queuecumber.apply('start', jsonb_build_object(
    'namespace', 'cloud',
    'tenant', %s::text,
    'workflow', %s::text,
    'run', gen_random_uuid(),
    'key', gen_random_uuid(),
    'input', %s::jsonb))
from generate_series(1, %s)
"""
_STAT_START_IDX = 19
_STAT_UTIME_IDX = 11
_STAT_STIME_IDX = 12
_STAT_MIN_FIELDS = 20
_SMAPS_MIN_PARTS = 2


@dataclass(frozen=True)
class LoadCase:
    """One workload configuration to execute against a worker layout."""

    label: str
    workflow: str
    payload: object
    window: int
    count: int
    group: int = 8
    idle_after_s: float = 0.0
    timeout_s: float = 120.0


@dataclass(frozen=True)
class Scenario:
    """One worker deployment topology and runtime environment."""

    name: str
    pools: dict[str, Any]
    replicas: int
    extra_env: dict[str, str]
    loads: list[LoadCase]


def _run(
    *args: str,
    env: dict[str, str] | None = None,
    timeout: float = 600,
    check: bool = True,
) -> str:
    res = subprocess.run(  # noqa: S603 - Invokes local docker/podman tooling.
        args,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout,
        check=False,
    )
    if check and res.returncode != 0:
        msg = (
            f"Command failed ({res.returncode}): {' '.join(args)}\n{res.stdout[-2000:]}"
        )
        raise RuntimeError(msg)
    return res.stdout.strip()


_CONTAINER_PIDS: dict[str, int] = {}
_CONTAINER_CGROUPS: dict[str, Path | None] = {}


def _container_root_pid(cid: str) -> int:
    pid = _CONTAINER_PIDS.get(cid)
    if pid is None:
        pid = int(_run("docker", "inspect", "-f", "{{.State.Pid}}", cid, timeout=15))
        _CONTAINER_PIDS[cid] = pid
    return pid


def _container_cgroup_dir(cid: str, root_pid: int) -> Path | None:
    if cid not in _CONTAINER_CGROUPS:
        cg_dir: Path | None = None
        try:
            for line in Path(f"/proc/{root_pid}/cgroup").read_text().splitlines():
                if line.startswith("0::"):
                    rel = line.removeprefix("0::").strip().lstrip("/")
                    candidate = Path("/sys/fs/cgroup") / rel
                    if candidate.exists():
                        cg_dir = candidate
                    break
        except OSError:
            cg_dir = None
        _CONTAINER_CGROUPS[cid] = cg_dir
    return _CONTAINER_CGROUPS[cid]


def _scan_proc_table() -> tuple[dict[int, list[int]], dict[int, tuple[str, int, str]]]:
    children: dict[int, list[int]] = {}
    info: dict[int, tuple[str, int, str]] = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
        except OSError:
            continue
        head, _, rest = stat.rpartition(")")
        pid_s, _, name = head.partition(" (")
        fields = rest.split()
        if len(fields) < _STAT_MIN_FIELDS:
            continue
        pid = int(pid_s)
        ppid = int(fields[1])
        children.setdefault(ppid, []).append(pid)
        info[pid] = (name, ppid, rest)
    return children, info


def _read_proc_entry(
    pid: int,
    info: dict[int, tuple[str, int, str]],
) -> dict[str, Any] | None:
    if pid not in info:
        return None
    name, ppid, rest = info[pid]
    fields = rest.split()
    rollup: dict[str, int] = {}
    try:
        for line in Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines():
            parts = line.split()
            if len(parts) >= _SMAPS_MIN_PARTS and parts[1].isdigit():
                rollup[parts[0].rstrip(":")] = int(parts[1])
    except OSError:
        return None
    return {
        "pid": pid,
        "ppid": ppid,
        "name": name,
        "start": fields[_STAT_START_IDX],
        "cpu_s": (int(fields[_STAT_UTIME_IDX]) + int(fields[_STAT_STIME_IDX])) / 100.0,
        "rollup": rollup,
    }


def _host_proc_tree(root_pid: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (rust_supervisors, python_executors) inside root_pid's tree."""
    children, info = _scan_proc_table()
    tree: set[int] = set()
    stack = [root_pid]
    while stack:
        cur = stack.pop()
        if cur not in tree:
            tree.add(cur)
            stack.extend(children.get(cur, ()))
    sup_procs = [
        d
        for pid in tree
        if pid in info
        and info[pid][0] == "queuecumber"
        and (d := _read_proc_entry(pid, info))
    ]
    sup_pids = {d["pid"] for d in sup_procs}
    py_procs = [
        d
        for pid in tree
        if pid in info
        and info[pid][0] == "python"
        and info[pid][1] in sup_pids
        and (d := _read_proc_entry(pid, info))
    ]
    return sup_procs, py_procs


def _sample_container_mem(cid: str) -> dict[str, Any]:
    root_pid = _container_root_pid(cid)
    sup_procs, py_procs = _host_proc_tree(root_pid)

    def sum_field(items: list[dict[str, Any]], key: str) -> int:
        return sum(int(i["rollup"].get(key, 0)) for i in items)

    cg_cur = 0
    cg_anon = 0
    cg_file = 0
    cg_dir = _container_cgroup_dir(cid, root_pid)
    if cg_dir is not None:
        with contextlib.suppress(OSError, ValueError):
            cg_cur = int((cg_dir / "memory.current").read_text().strip())
        try:
            for line in (cg_dir / "memory.stat").read_text().splitlines():
                k, v = line.split()
                if k == "anon":
                    cg_anon = int(v)
                elif k == "file":
                    cg_file = int(v)
        except OSError, ValueError:
            pass

    return {
        "python_procs": len(py_procs),
        "python_pss_kib": sum_field(py_procs, "Pss"),
        "python_anon_kib": sum_field(py_procs, "Pss_Anon"),
        "python_file_kib": sum_field(py_procs, "Pss_File"),
        "python_thp_kib": sum_field(py_procs, "AnonHugePages"),
        "python_rss_kib": sum_field(py_procs, "Rss"),
        "rust_pss_kib": sum_field(sup_procs, "Pss"),
        "total_pss_kib": sum_field(py_procs + sup_procs, "Pss"),
        "cgroup_current_bytes": cg_cur,
        "cgroup_anon_bytes": cg_anon,
        "cgroup_file_bytes": cg_file,
    }


def _sample_cpu(pg_cid: str, workers: list[str]) -> dict[str, float]:
    counters: dict[str, float] = {}
    for cid in workers:
        sup_procs, py_procs = _host_proc_tree(_container_root_pid(cid))
        for d in sup_procs:
            counters[f"rust/{cid}/{d['pid']}/{d['start']}"] = d["cpu_s"]
        for d in py_procs:
            counters[f"python/{cid}/{d['pid']}/{d['start']}"] = d["cpu_s"]
    pg_pid = _container_root_pid(pg_cid)
    pg_cg = _container_cgroup_dir(pg_cid, pg_pid)
    if pg_cg is not None:
        try:
            stat = dict(
                line.split() for line in (pg_cg / "cpu.stat").read_text().splitlines()
            )
            counters["postgres"] = int(stat["usage_usec"]) / 1e6
        except OSError, KeyError, ValueError:
            counters["postgres"] = 0.0
    return counters


def _sample_workers_mem(workers: list[str]) -> dict[str, Any]:
    with ThreadPoolExecutor(max_workers=max(1, len(workers))) as ex:
        rows = list(ex.map(_sample_container_mem, workers))
    keys = rows[0].keys()
    agg = {k: sum(int(r[k]) for r in rows) for k in keys}
    agg["replicas"] = len(workers)
    return agg


def _to_mib(val_kib: int) -> float:
    return round(val_kib / 1024.0, 2)


def _bytes_to_mib(val_bytes: int) -> float:
    return round(val_bytes / (1024.0 * 1024.0), 2)


def _compact_mem(sample: dict[str, Any]) -> dict[str, Any]:
    return {
        "replicas": sample["replicas"],
        "python_procs": sample["python_procs"],
        "python_pss_mib": _to_mib(sample["python_pss_kib"]),
        "python_anon_mib": _to_mib(sample["python_anon_kib"]),
        "python_file_mib": _to_mib(sample["python_file_kib"]),
        "python_thp_mib": _to_mib(sample["python_thp_kib"]),
        "python_rss_mib": _to_mib(sample["python_rss_kib"]),
        "rust_pss_mib": _to_mib(sample["rust_pss_kib"]),
        "total_pss_mib": _to_mib(sample["total_pss_kib"]),
        "cgroup_current_mib": _bytes_to_mib(sample["cgroup_current_bytes"]),
        "cgroup_anon_mib": _bytes_to_mib(sample["cgroup_anon_bytes"]),
        "cgroup_file_mib": _bytes_to_mib(sample["cgroup_file_bytes"]),
    }


def _peak_mem(samples: list[dict[str, Any]]) -> dict[str, Any]:
    best = max(samples, key=lambda s: s["python_pss_kib"])
    compact = _compact_mem(best)
    compact["samples"] = len(samples)
    compact["peak_cgroup_current_mib"] = _bytes_to_mib(
        max(s["cgroup_current_bytes"] for s in samples),
    )
    compact["peak_cgroup_anon_mib"] = _bytes_to_mib(
        max(s["cgroup_anon_bytes"] for s in samples),
    )
    return compact


class MemLab:
    """Manage one disposable PostgreSQL container and reusable runtime image."""

    def __init__(
        self,
        image: str,
        *,
        build_image: bool,
        limits: tuple[str, ...] = (),
    ) -> None:
        """Initialize lab identifiers and image settings."""
        self.name = "qcml" + uuid4().hex[:10]
        self.network = self.name
        self.image = image
        self.build_image = build_image
        self.limits = limits
        self.pwd = secrets.token_hex(16)
        self.worker_pwd = secrets.token_hex(16)
        self.env = os.environ.copy()
        self.dsn = ""
        self.worker_dsn = ""
        self.db: psycopg.Connection | None = None
        self.generation = 1

    def __enter__(self) -> Self:
        """Build image if requested, launch PostgreSQL, and run migrations."""
        if self.build_image:
            print(
                f"[build] docker build --target runtime -t {self.image} .",
                flush=True,
            )
            _run(
                "docker",
                "build",
                "--target",
                "runtime",
                "-t",
                self.image,
                ".",
                timeout=900,
            )
        _run("docker", "network", "create", self.network)
        _run(
            "docker",
            "run",
            "-d",
            "--rm",
            *self.limits,
            "--network",
            self.network,
            "--name",
            self.name,
            "-e",
            f"POSTGRES_PASSWORD={self.pwd}",
            "-p",
            "127.0.0.1::5432",
            POSTGRES_IMAGE,
            "-c",
            "shared_preload_libraries=pg_stat_statements",
            "-c",
            "pg_stat_statements.track=all",
            "-c",
            "max_connections=250",
            "-c",
            "track_commit_timestamp=on",
            "-c",
            "track_functions=pl",
        )
        port = _run("docker", "port", self.name, "5432").split(":")[-1]
        pg_host = _run(
            "docker",
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            self.name,
        )
        self.dsn = f"postgresql://postgres:{self.pwd}@127.0.0.1:{port}/postgres"
        pg_internal_dsn = f"postgresql://postgres:{self.pwd}@{pg_host}/postgres"

        def connect_ready() -> psycopg.Connection | None:
            try:
                return psycopg.connect(
                    self.dsn,
                    autocommit=True,
                    connect_timeout=3,
                    options=(
                        "-c search_path=queuecumber,public -c statement_timeout=30000"
                    ),
                )
            except psycopg.OperationalError:
                return None

        self.db = wait(connect_ready, seconds=45)
        self.db.execute(
            "create extension if not exists pg_stat_statements with schema public",
        )
        runner = [
            "docker",
            "run",
            "--rm",
            "--network",
            self.network,
            "-e",
            f"QUEUECUMBER_LISTEN_DSN={pg_internal_dsn}",
            "-e",
            "QUEUECUMBER_APP=examples.lab.memload:app",
            self.image,
        ]
        _run(*runner, "queuecumber", "db", "migrate")
        roles_sql = _run(*runner, "queuecumber", "db", "sql", "roles")
        self.db.execute(roles_sql)
        self.db.execute(
            f"create role runner login password '{self.worker_pwd}' in role qc_worker",
        )
        self.worker_dsn = f"postgresql://runner:{self.worker_pwd}@{pg_host}/postgres"
        return self

    def __exit__(self, *_: object) -> None:
        """Close the DB connection and tear down the lab container and network."""
        if self.db is not None:
            self.db.close()
        _run("docker", "stop", "-t", "2", self.name, check=False)
        _run("docker", "network", "rm", self.network, check=False)

    def _cmd_shim(self, *args: str) -> str:
        return _run(*args, env=self.env, timeout=60)

    def cmd(self, *args: str) -> str:
        """Provide the minimal Lab interface expected by bench.capacity.cpu."""
        return self._cmd_shim(*args)

    def _write_override(self, extra_env: dict[str, str], tmpdir: str) -> Path:
        lines = ["services:", "  worker:", "    environment:"]
        for key, val in extra_env.items():
            lines.append(f'      {key}: "{val}"')
        path = Path(tmpdir) / "override.yaml"
        path.write_text("\n".join(lines) + "\n")
        return path

    def run_scenario(self, scenario: Scenario) -> dict[str, Any]:
        """Start workers for one scenario, execute all load cases, and tear down."""
        assert self.db is not None  # noqa: S101
        build = f"b{self.generation}"
        project = f"{self.name}-{scenario.name}"
        compose_env = self.env | {
            "QC_IMAGE": self.image,
            "QC_NETWORK": self.network,
            "QC_BUILD": build,
            "QUEUECUMBER_APP": "examples.lab.memload:app",
            "WORKER_DSN": self.worker_dsn,
            "QUEUECUMBER_POOLS": json.dumps(scenario.pools),
            "FAIL_WARM": "no",
        }
        print(
            f"\n=== Scenario: {scenario.name} (replicas={scenario.replicas}, "
            f"pools={scenario.pools}, env={scenario.extra_env}) ===",
            flush=True,
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            compose_args = [
                "docker",
                "compose",
                "-p",
                project,
                "-f",
                str(DEPLOYMENT_COMPOSE),
            ]
            if scenario.extra_env:
                override = self._write_override(scenario.extra_env, tmpdir)
                compose_args.extend(["-f", str(override)])
            try:
                _run(
                    *compose_args,
                    "up",
                    "-d",
                    "--scale",
                    f"worker={scenario.replicas}",
                    env=compose_env,
                )

                def workers_ready() -> bool:
                    row = self.db.execute(  # type: ignore[union-attr]
                        "select count(*) from worker_sessions "
                        "where build=%s and ready and mode='SERVING' "
                        "and expires_at>now()",
                        (build,),
                    ).fetchone()
                    return bool(row and row[0] >= scenario.replicas)

                wait(workers_ready, seconds=60)
                new_gen = self.db.execute(
                    "select runtime('activate', %s)",
                    (
                        Jsonb(
                            {
                                "group": "cloud",
                                "build": build,
                                "generation": self.generation,
                                "key": f"activate-{build}-{self.generation}",
                            },
                        ),
                    ),
                ).fetchone()[0]
                self.generation = int(new_gen)

                workers = _run(
                    *compose_args,
                    "ps",
                    "-q",
                    "worker",
                    env=compose_env,
                ).splitlines()
                workers = [w.strip() for w in workers if w.strip()]
                if len(workers) != scenario.replicas:
                    msg = f"Expected {scenario.replicas} workers, got {workers}"
                    raise RuntimeError(msg)

                idle_mem = _compact_mem(_sample_workers_mem(workers))
                print(
                    f"  [idle] procs={idle_mem['python_procs']} "
                    f"py_pss={idle_mem['python_pss_mib']} MiB "
                    f"(anon={idle_mem['python_anon_mib']}, "
                    f"thp={idle_mem['python_thp_mib']}) "
                    f"cg={idle_mem['cgroup_current_mib']} MiB",
                    flush=True,
                )

                results: list[dict[str, Any]] = []
                for case in scenario.loads:
                    res = self._run_load(scenario.name, workers, case)
                    results.append(res)
                return {
                    "scenario": scenario.name,
                    "build": build,
                    "replicas": scenario.replicas,
                    "pools": scenario.pools,
                    "extra_env": scenario.extra_env,
                    "idle": idle_mem,
                    "loads": results,
                }
            finally:
                _run(*compose_args, "down", "-t", "5", env=compose_env, check=False)

    def drive_window(
        self,
        scenario_name: str,
        tenant: str,
        case: LoadCase,
    ) -> float:
        """Keep up to one window of unfinished workflows in the journal."""
        assert self.db is not None  # noqa: S101
        sent = 0
        group = min(case.group, case.window, case.count)
        start = time.monotonic()
        while True:
            if time.monotonic() - start > case.timeout_s:
                msg = (
                    f"Timeout in {scenario_name}/{case.label} "
                    f"(sent={sent}/{case.count})"
                )
                raise TimeoutError(msg)
            active = self.db.execute(
                "select count(*) from runs where tenant=%s and closed_at is null",
                (tenant,),
            ).fetchone()[0]
            if sent == case.count and active == 0:
                return time.monotonic() - start
            if sent < case.count and active + group <= case.window:
                batch = min(group, case.count - sent)
                self.db.execute(
                    SUBMIT_SQL,
                    (tenant, case.workflow, json.dumps(case.payload), batch),
                )
                sent += batch
            else:
                time.sleep(0.005)

    def _run_load(
        self,
        scenario_name: str,
        workers: list[str],
        case: LoadCase,
    ) -> dict[str, Any]:
        assert self.db is not None  # noqa: S101
        tenant = f"{scenario_name}-{case.label}-{uuid4().hex[:6]}"
        # Warm 8 quick runs for mixed/empty workloads before sampling CPU & RAM.
        warm_tenant = f"warm-{tenant}"
        self.db.execute(
            SUBMIT_SQL,
            (warm_tenant, case.workflow, json.dumps(case.payload), min(8, case.count)),
        )
        wait(
            lambda: (
                self.db.execute(  # type: ignore[union-attr]
                    "select count(*) from runs where tenant=%s and closed_at is null",
                    (warm_tenant,),
                ).fetchone()[0]
                == 0
            ),
            seconds=45,
        )

        # Reset idle wait slightly so post-warmup baseline is clean.
        samples: list[dict[str, Any]] = [_sample_workers_mem(workers)]
        stop_evt = threading.Event()

        def sampler() -> None:
            while not stop_evt.wait(0.4):
                try:
                    samples.append(_sample_workers_mem(workers))
                except RuntimeError:
                    return

        cpu_before = _sample_cpu(self.name, workers)
        sampler_thread = threading.Thread(target=sampler, daemon=True)
        sampler_thread.start()
        try:
            elapsed = self.drive_window(scenario_name, tenant, case)
        finally:
            stop_evt.set()
            sampler_thread.join(timeout=5)
        samples.append(_sample_workers_mem(workers))
        cpu_after = _sample_cpu(self.name, workers)

        succeeded = self.db.execute(
            "select count(*) from runs where tenant=%s and status='SUCCEEDED'",
            (tenant,),
        ).fetchone()[0]
        attempts_done = self.db.execute(
            "select count(*) from attempts a join runs r using(run_id) "
            "where r.tenant=%s and a.state='DONE'",
            (tenant,),
        ).fetchone()[0]
        if succeeded != case.count:
            msg = f"Expected {case.count} succeeded runs, got {succeeded}"
            raise RuntimeError(msg)

        lat_row = self.db.execute(
            """
            select
                percentile_cont(0.50) within group (order by ms),
                percentile_cont(0.95) within group (order by ms),
                percentile_cont(0.99) within group (order by ms)
            from (
                select extract(epoch from (r.closed_at - r.eligible_at)) * 1000.0 as ms
                from runs r where r.tenant=%s
            ) t
            """,
            (tenant,),
        ).fetchone()
        lat = {
            "p50_ms": round(float(lat_row[0] or 0.0), 2),
            "p95_ms": round(float(lat_row[1] or 0.0), 2),
            "p99_ms": round(float(lat_row[2] or 0.0), 2),
        }

        peak = _peak_mem(samples)
        post_idle = None
        if case.idle_after_s > 0:
            time.sleep(case.idle_after_s)
            post_idle = _compact_mem(_sample_workers_mem(workers))

        cpu_ms = None
        if cpu_before.keys() == cpu_after.keys():
            cpu_ms = cpu_costs(cpu_before, cpu_after, case.count)

        runs_s = round(case.count / elapsed, 2)
        att_s = round(attempts_done / elapsed, 2)
        print(
            f"  [{case.label:14s}] {runs_s:6.1f} runs/s ({att_s:6.1f} att/s) "
            f"p50={lat['p50_ms']:5.1f} p95={lat['p95_ms']:5.1f}ms | "
            f"peak py_pss={peak['python_pss_mib']:6.1f} MiB "
            f"(anon={peak['python_anon_mib']:5.1f}) "
            f"cg={peak['peak_cgroup_current_mib']:6.1f} MiB"
            + (
                f" | post_idle={post_idle['python_pss_mib']:5.1f} MiB"
                if post_idle
                else ""
            ),
            flush=True,
        )
        return {
            "label": case.label,
            "workflow": case.workflow,
            "window": case.window,
            "runs": case.count,
            "attempts": attempts_done,
            "elapsed_s": round(elapsed, 3),
            "runs_s": runs_s,
            "attempts_s": att_s,
            "latency": lat,
            "cpu_ms_per_run": cpu_ms,
            "peak": peak,
            "post_idle": post_idle,
        }


def _build_scenarios() -> list[Scenario]:
    mixed_job = {"delay_ms": 10, "churn_kb": 0, "survivors": 0, "payload": "ord-12345"}
    churn_job = {"delay_ms": 5, "churn_kb": 8192, "survivors": 12, "payload": "churn"}
    cpu_job = {"repeats": 1}  # ~10-15 ms pure-Python subset-sum per attempt
    shared_mux = {
        "shared": {
            "processes": 1,
            "pools": {"workflow": 8, "async_io": 16, "blocking_io": 16},
        },
    }
    mixed_w64 = LoadCase(
        "mixed_w64",
        "memload.wf_mixed.v1",
        mixed_job,
        window=64,
        count=256,
        group=16,
        idle_after_s=2.0,
    )
    mixed_w128 = LoadCase(
        "mixed_w128",
        "memload.wf_mixed.v1",
        mixed_job,
        window=128,
        count=512,
        group=32,
        idle_after_s=2.0,
    )
    empty_w256 = LoadCase(
        "empty_w256",
        "memload.empty.v1",
        "ok",
        window=256,
        count=1024,
        group=32,
    )
    cpu_w64 = LoadCase(
        "cpu_w64",
        "memload.wf_cpu.v1",
        cpu_job,
        window=64,
        count=256,
        group=16,
    )
    churn_case = LoadCase(
        "churn_w16",
        "memload.wf_sync.v1",
        churn_job,
        window=16,
        count=128,
        group=8,
        idle_after_s=4.0,
    )
    return [
        # A. Zero-dep protobuf lean floor
        Scenario(
            "lean_shared_1p",
            shared_mux,
            1,
            {"MEMLOAD_HEAVY": "0"},
            [
                LoadCase(
                    "empty_w128",
                    "memload.empty.v1",
                    "ok",
                    window=128,
                    count=512,
                    group=32,
                ),
                mixed_w64,
            ],
        ),
        # B. Fragmented churn A/B with delayed idle trim (1.5s delay, 4.0s idle wait)
        Scenario("churn_pymalloc", shared_mux, 1, {"MEMLOAD_HEAVY": "1"}, [churn_case]),
        Scenario(
            "churn_malloc_trim",
            shared_mux,
            1,
            {
                "MEMLOAD_HEAVY": "1",
                "PYTHONMALLOC": "malloc",
                "MALLOC_ARENA_MAX": "2",
                "QUEUECUMBER_MALLOC_TRIM": "1",
                "QUEUECUMBER_MALLOC_TRIM_DELAY_S": "1.5",
            },
            [churn_case],
        ),
        # C. Replica scaling (1/2/4 workers x 1 shared heavy proc)
        Scenario(
            "heavy_shared_1w",
            shared_mux,
            1,
            {"MEMLOAD_HEAVY": "1"},
            [empty_w256, mixed_w128, cpu_w64],
        ),
        Scenario(
            "heavy_shared_2w",
            shared_mux,
            2,
            {"MEMLOAD_HEAVY": "1"},
            [empty_w256, mixed_w128, cpu_w64],
        ),
        Scenario(
            "heavy_shared_4w",
            shared_mux,
            4,
            {"MEMLOAD_HEAVY": "1"},
            [empty_w256, mixed_w128, cpu_w64],
        ),
    ]


def _render_markdown(results: list[dict[str, Any]]) -> str:
    lines = [
        "# Memory Reduction & Max-Load Benchmark",
        "",
        (
            "| Scenario | Procs | Load | Runs/s | Att/s | p50 ms | p95 ms "
            "| Idle PSS | Peak PSS (Anon) | Peak cgroup | Post-idle PSS |"
        ),
        "|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for sc in results:
        idle_pss = sc["idle"]["python_pss_mib"]
        procs = sc["idle"]["python_procs"]
        for ld in sc["loads"]:
            peak = ld["peak"]
            post = (
                f"{ld['post_idle']['python_pss_mib']:.1f}" if ld["post_idle"] else "—"
            )
            lines.append(
                f"| `{sc['scenario']}` | {procs} | `{ld['label']}` "
                f"| {ld['runs_s']:.1f} | {ld['attempts_s']:.1f} "
                f"| {ld['latency']['p50_ms']:.1f} | {ld['latency']['p95_ms']:.1f} "
                f"| {idle_pss:.1f} MiB "
                f"| {peak['python_pss_mib']:.1f} ({peak['python_anon_mib']:.1f}) "
                f"| {peak['peak_cgroup_current_mib']:.1f} MiB | {post} |",
            )
    return "\n".join(lines) + "\n"


def main() -> None:
    """Run the full memory reduction and max-load benchmark matrix."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="qc-memload:runtime")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--only", nargs="*", default=[])
    args = parser.parse_args()

    ts = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    out_dir = Path("reports") / f"memory-load-{ts}"
    out_dir.mkdir(parents=True, exist_ok=True)
    scenarios = _build_scenarios()
    if args.only:
        wanted = set(args.only)
        scenarios = [s for s in scenarios if s.name in wanted]
    if not scenarios:
        parser.error("No scenarios matched --only")

    results: list[dict[str, Any]] = []
    with MemLab(args.image, build_image=not args.skip_build) as lab:
        for sc in scenarios:
            results.append(lab.run_scenario(sc))
            (out_dir / "results.json").write_text(
                json.dumps(results, indent=2) + "\n",
            )
            (out_dir / "summary.md").write_text(_render_markdown(results))
    print(f"\nSaved report to {out_dir / 'summary.md'}", flush=True)
    print(_render_markdown(results), flush=True)


if __name__ == "__main__":
    main()
