# SPDX-FileCopyrightText: Queuecumber contributors

"""Multi-core CPU scaling, isolation, and cross-engine benchmark harness."""

import argparse
import json
import os
import secrets
import shutil
import socket
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING, Any, Unpack
from uuid import uuid4

from bench.capacity import STATEMENTS, cgroup_cpu_usec, cpu, cpu_costs, peak_slots
from bench.load import quantiles, record
from examples.lab.scaling import (
    CALIBRATION_LENGTHS,
    CpuJob,
    calibrate_repeats,
    run_cpu_job,
)
from examples.workloads.cpu_bound import BAR_MM
from tests.release.lab import POSTGRES_IMAGE, Lab, _CommandOptions, wait

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable

TEMPORAL_IMAGE = "docker.io/temporalio/auto-setup:1.29.7"
TEMPORAL_SDK_SPEC = "temporalio==1.38.0"
SUBMIT_JSON = """
select queuecumber.apply('start',jsonb_build_object(
    'namespace','cloud','tenant',%s::text,'workflow',%s::text,
    'run',gen_random_uuid(),'key',gen_random_uuid(),'input',%s::jsonb))
from generate_series(1,%s)
"""
DEFAULT_TIMEOUT = 180
DEFAULT_GROUP = 4
IO_DELAY_MS = 10
MAX_POOL_SLOTS = 16
MIXED_IO_WINDOW = 4


@dataclass(frozen=True)
class WorkloadSpec:
    """Calibrated CPU job and its precomputed deterministic expected output."""

    job: CpuJob
    expected_cuts: list[int]
    expected_total: int


@dataclass(frozen=True)
class BurstSpec:
    """Parameters for a single bounded-window CPU burst measurement."""

    tenant: str
    workers: list[str]
    pools: dict[str, int]
    workload: WorkloadSpec
    count: int
    window: int
    warmup: int = 2


@dataclass(frozen=True)
class ScenarioContext:
    """Shared context passed to each scaling benchmark scenario."""

    image: str
    workload: WorkloadSpec
    out_dir: Path


def parse_proc_status_memory(text: str) -> dict[str, int | None]:
    """Extract VmRSS and VmSwap (KiB) from a Linux /proc/<pid>/status snapshot."""
    rss_kib = None
    swap_kib = None
    for line in text.splitlines():
        if line.startswith("VmRSS:"):
            rss_kib = int(line.split()[1])
        elif line.startswith("VmSwap:"):
            swap_kib = int(line.split()[1])
    return {
        "rss_kib": rss_kib,
        "swap_kib": swap_kib,
        "total_kib": complete_sum([rss_kib, swap_kib]),
    }


def parse_cgroup_memory(
    current_text: str | None,
    swap_text: str | None = None,
) -> dict[str, int | None]:
    """Keep unavailable cgroup counters distinct from a measured zero."""
    current = (
        int(current_text) if current_text and current_text.strip().isdigit() else None
    )
    swap = int(swap_text) if swap_text and swap_text.strip().isdigit() else None
    return {
        "current_bytes": current,
        "swap_bytes": swap,
        "total_bytes": complete_sum([current, swap]),
    }


def complete_sum(values: Iterable[int | None]) -> int | None:
    """Only report totals when every component was measured."""
    total = None
    for value in values:
        if value is None:
            return None
        total = (total or 0) + value
    return total


def aggregate_memory(
    proc_statuses: Iterable[str],
    cgroup_current: str | None = None,
    cgroup_swap: str | None = None,
) -> dict[str, int | None]:
    """Sum swap-inclusive process memory and attach optional cgroup v2 totals."""
    rows = [parse_proc_status_memory(text) for text in proc_statuses]
    rss = complete_sum(row["rss_kib"] for row in rows)
    swap = complete_sum(row["swap_kib"] for row in rows)
    cg = parse_cgroup_memory(cgroup_current, cgroup_swap)
    return {
        "rss_kib": rss,
        "swap_kib": swap,
        "total_kib": complete_sum([rss, swap]),
        "cgroup_current_bytes": cg["current_bytes"],
        "cgroup_swap_bytes": cg["swap_bytes"],
        "cgroup_total_bytes": cg["total_bytes"],
    }


def scaling_metrics(
    baseline_tps: float,
    measured_tps: float,
    n_slots: int,
) -> dict[str, float]:
    """Compute speedup S(N) and parallel efficiency E(N) = S(N) / N."""
    if baseline_tps <= 0 or measured_tps < 0 or n_slots < 1:
        msg = "baseline_tps and n_slots must be positive; measured_tps non-negative"
        raise ValueError(msg)
    speedup = measured_tps / baseline_tps
    return {
        "speedup": round(speedup, 4),
        "efficiency": round(speedup / n_slots, 4),
    }


def pid_balance(counts: dict[str | int, int] | list[int]) -> dict[str, int | float]:
    """Summarize task balance across distinct executing worker PIDs."""
    values = list(counts.values()) if isinstance(counts, dict) else list(counts)
    positive = [v for v in values if v > 0]
    if not positive:
        return {
            "distinct_pids": 0,
            "min": 0,
            "max": 0,
            "total": 0,
            "min_max_ratio": 0.0,
        }
    lo = min(positive)
    hi = max(positive)
    return {
        "distinct_pids": len(positive),
        "min": lo,
        "max": hi,
        "total": sum(positive),
        "min_max_ratio": round(lo / hi, 4),
    }


def distribution_fairness(counts: list[int]) -> dict[str, int | float]:
    """Compute replica distribution fairness including Jain's index and CV."""
    if not counts:
        return {
            "replicas": 0,
            "total": 0,
            "min": 0,
            "max": 0,
            "mean": 0.0,
            "min_max_ratio": 0.0,
            "cv": 0.0,
            "jain": 0.0,
        }
    if any(c < 0 for c in counts):
        msg = "counts must be non-negative"
        raise ValueError(msg)
    n = len(counts)
    total = sum(counts)
    lo = min(counts)
    hi = max(counts)
    mean = total / n
    sq_sum = sum(c * c for c in counts)
    jain = (total * total) / (n * sq_sum) if sq_sum > 0 else 0.0
    cv = (statistics.pstdev(counts) / mean) if mean > 0 else 0.0
    return {
        "replicas": n,
        "total": total,
        "min": lo,
        "max": hi,
        "mean": round(mean, 3),
        "min_max_ratio": round(lo / hi, 4) if hi > 0 else 0.0,
        "cv": round(cv, 4),
        "jain": round(jain, 4),
    }


def latency_summary(values_ms: Iterable[float]) -> dict[str, float]:
    """Extend bench.load.quantiles with min, max, and mean latency in ms."""
    seq = list(values_ms)
    if not seq:
        return {}
    out = quantiles(seq)
    out["min"] = round(min(seq), 3)
    out["max"] = round(max(seq), 3)
    out["mean"] = round(statistics.fmean(seq), 3)
    return out


def parse_docker_ncpu(output: str | None) -> int:
    """Parse docker/podman info NCPU gracefully, falling back to os.cpu_count()."""
    fallback = os.cpu_count() or 1
    if not output:
        return fallback
    stripped = output.strip()
    if not stripped:
        return fallback
    first = stripped.split()[0]
    try:
        parsed = int(first)
    except ValueError:
        try:
            data = json.loads(stripped)
        except json.JSONDecodeError:
            return fallback
        if isinstance(data, dict):
            for path in (
                ("NCPU",),
                ("host", "cpus"),
            ):
                node: Any = data
                for key in path:
                    node = node.get(key) if isinstance(node, dict) else None
                if isinstance(node, int) and node > 0:
                    return node
        return fallback
    return parsed if parsed > 0 else fallback


def compose_override_args(override_path: str | None = None) -> list[str]:
    """Return Compose override flags when BENCH_COMPOSE_OVERRIDE is configured."""
    raw = (
        os.environ.get("BENCH_COMPOSE_OVERRIDE")
        if override_path is None
        else override_path
    )
    if not raw:
        return []
    path = Path(raw)
    if not path.is_file():
        msg = f"BENCH_COMPOSE_OVERRIDE file does not exist: {path}"
        raise FileNotFoundError(msg)
    return ["-f", str(path.resolve())]


def parse_topology(spec: str) -> tuple[int, int]:
    """Parse a '<replicas>x<isolated_slots>' topology specification."""
    left, sep, right = spec.lower().partition("x")
    if sep != "x":
        msg = f"Invalid topology {spec!r}; expected <replicas>x<slots>"
        raise ValueError(msg)
    replicas = int(left)
    slots = int(right)
    if replicas < 1 or not 1 <= slots <= MAX_POOL_SLOTS:
        msg = f"Invalid topology bounds in {spec!r}"
        raise ValueError(msg)
    return replicas, slots


def build_cpu_job(
    target_ms: float,
    repeats: int | None = None,
    lengths: list[int] | None = None,
    capacity: int = BAR_MM,
) -> tuple[CpuJob, list[int], int]:
    """Build a calibrated CpuJob and precompute its exact deterministic output."""
    pieces = CALIBRATION_LENGTHS if lengths is None else list(lengths)
    chosen = (
        calibrate_repeats(target_ms, pieces, capacity) if repeats is None else repeats
    )
    job = CpuJob(lengths=pieces, capacity=capacity, repeats=chosen)
    expected = run_cpu_job(job)
    return job, expected.cuts, expected.total


def verify_cpu_outputs(
    rows: list[tuple[str, str, int, dict[str, Any]]],
    expected_count: int,
    expected_cuts: list[int],
    expected_total: int,
) -> dict[str, Any]:
    """Validate unique run IDs, single commit events, exact cuts, and PID counts."""
    if len(rows) != expected_count:
        msg = f"Expected {expected_count} completed runs, observed {len(rows)}"
        raise ValueError(msg)
    seen: set[str] = set()
    pid_counts: dict[str, int] = {}
    exec_ms: list[float] = []
    cpu_ms: list[float] = []
    for run_id, status, succeeded_events, result in rows:
        if run_id in seen:
            msg = f"Duplicate run_id {run_id}"
            raise ValueError(msg)
        seen.add(run_id)
        if status != "SUCCEEDED" or succeeded_events != 1:
            msg = (
                f"Invalid terminal state for {run_id}: "
                f"{status}, events={succeeded_events}"
            )
            raise ValueError(msg)
        if result.get("cuts") != expected_cuts or result.get("total") != expected_total:
            msg = f"Output mismatch for {run_id}"
            raise ValueError(msg)
        pid = str(int(result["pid"]))
        pid_counts[pid] = pid_counts.get(pid, 0) + 1
        exec_ms.append(float(result["exec_ms"]))
        if result.get("cpu_ms") is not None:
            cpu_ms.append(float(result["cpu_ms"]))
    return {
        "pid_counts": dict(sorted(pid_counts.items())),
        "pid_balance": pid_balance(pid_counts),
        "exec_ms": latency_summary(exec_ms),
        "sum_exec_ms": round(sum(exec_ms), 2),
        "sum_cpu_ms": sum(cpu_ms) if len(cpu_ms) == expected_count else None,
    }


def cpu_delta_ms(before: int | None, after: int | None) -> float | None:
    """Convert a complete, monotonic cgroup window to milliseconds."""
    return (
        (after - before) / 1000
        if before is not None and after is not None and after >= before
        else None
    )


def parallel_ratio(wall_ms: float, sum_cpu_ms: float | None) -> float | None:
    """Compare burst wall time with measured CPU work across all jobs."""
    if sum_cpu_ms is None or sum_cpu_ms <= 0 or wall_ms <= 0:
        return None
    return round(wall_ms / sum_cpu_ms, 4)


def verify_parallelism(  # noqa: PLR0913 - keep elapsed time for existing callers
    wall_ms: float,
    sum_exec_ms: float,
    distinct_pids: int,
    *,
    min_pids: int,
    sum_cpu_ms: float | None = None,
    max_ratio: float = 0.45,
) -> dict[str, float | int | bool | None]:
    """Check multi-core speedup against total CPU execution work."""
    ratio = parallel_ratio(wall_ms, sum_cpu_ms)
    ok = ratio is not None and ratio < max_ratio and distinct_pids >= min_pids
    return {
        "wall_ms": round(wall_ms, 3),
        "sum_exec_ms": round(sum_exec_ms, 3),
        "sum_cpu_ms": sum_cpu_ms,
        "ratio": ratio,
        "max_ratio": max_ratio,
        "distinct_pids": distinct_pids,
        "min_pids": min_pids,
        "ok": ok,
    }


def build_runtime_image(tag: str) -> None:
    """Build the Queuecumber release runtime image once for reuse across trials."""
    subprocess.run(  # noqa: S603
        ["docker", "build", "--target", "runtime", "-t", tag, "."],  # noqa: S607
        check=True,
        timeout=600,
    )


def remove_image(tag: str) -> None:
    """Best-effort removal of a disposable benchmark image."""
    subprocess.run(  # noqa: S603
        ["docker", "image", "rm", tag],  # noqa: S607
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=60,
    )


def format_peak_memory(peak: dict[str, Any]) -> str:
    """Label RSS separately when the swap-inclusive total is unavailable."""
    if peak.get("total_kib") is not None:
        return f"ram={peak['total_kib']}KiB"
    if peak.get("rss_kib") is not None:
        return f"rss={peak['rss_kib']}KiB"
    return "ram=unavailable"


def _format_summary(report: dict[str, Any]) -> str:
    """Render a compact text summary of collected scaling measurements."""
    lines = [f"report: {report['output_dir']}"]
    if vertical := report.get("vertical"):
        lines.append("vertical:")
        lines.extend(
            f"  iso={row['isolated_slots']} wf={row['workflow_slots']} "
            f"runs/s={row['runs_s']} spread={row['runs_s_spread']} "
            f"S={row['speedup']} E={row['efficiency']} "
            f"p95={row['latency_ms'].get('p95')}ms "
            f"pids={row['pid_balance']['distinct_pids']} "
            f"{format_peak_memory(row['peak_memory'])} "
            f"cpu={row['cpu_ms_per_run']}"
            for row in vertical
        )
    if horizontal := report.get("horizontal"):
        lines.append("horizontal:")
        lines.extend(
            f"  topo={row['topology']} runs/s={row['runs_s']} "
            f"jain={row['replica_fairness']['jain']} "
            f"ratio={row['replica_fairness']['min_max_ratio']} "
            f"{format_peak_memory(row['peak_memory'])} "
            f"cpu={row['cpu_ms_per_run']}"
            for row in horizontal
        )
    if mixed := report.get("mixed"):
        lines.append(
            f"mixed: io_runs={mixed['io_runs']} "
            f"cpu_runs={mixed['cpu_runs']} cpu_runs/s={mixed['cpu_runs_s']} "
            f"heartbeats_healthy={mixed['heartbeats_healthy']}",
        )
        for name, group in mixed["io_by_cpu_window"].items():
            p95 = group["latency_ms"].get("p95")
            latency = f"{p95}ms" if p95 is not None else "unavailable"
            lines.append(f"  io_{name}: runs={group['runs']} p95={latency}")
    if cross := report.get("cross_engine"):
        lines.append("cross-engine:")
        lines.extend(
            f"  engine={row['engine']} mode={row.get('mode', 'isolated')} "
            f"cores={row['cores']} runs/s={row['runs_s']} "
            f"ratio={row['parallel_ratio']} "
            f"pids={row['pid_balance']['distinct_pids']}"
            for row in cross
        )
    return "\n".join(lines)


class ScalingLab(Lab):
    """Disposable PostgreSQL 15 lab configured for multi-core scaling benchmarks."""

    def __init__(
        self,
        *,
        image: str | None = None,
        report_dir: Path | None = None,
        extra_compose_files: list[str] | None = None,
    ) -> None:
        """Initialize the scaling lab, optionally reusing a prebuilt runtime image."""
        self._prebuilt_image = image
        self._extra_compose_files = list(extra_compose_files or [])
        prior_lab_dir = os.environ.get("QC_LAB_DIR")
        if report_dir is not None:
            os.environ["QC_LAB_DIR"] = str(report_dir)
        try:
            super().__init__()
        finally:
            if report_dir is not None:
                if prior_lab_dir is None:
                    os.environ.pop("QC_LAB_DIR", None)
                else:
                    os.environ["QC_LAB_DIR"] = prior_lab_dir
        self.env["QUEUECUMBER_APP"] = "examples.lab.scaling:app"
        if image is not None:
            self.image = image
            self.env["QC_IMAGE"] = image

    def postgres_settings(self) -> tuple[str, ...]:
        """Enable pg_stat_statements for nested PL/pgSQL attribution."""
        return (
            "-c",
            "shared_preload_libraries=pg_stat_statements",
            "-c",
            "pg_stat_statements.track=all",
        )

    def setup(self) -> None:
        """Prepare PostgreSQL 15 and reuse or build the runtime image."""
        self.cmd("git", "rev-parse", "HEAD")
        if self._prebuilt_image is None:
            self.image = self.name + ":scaling"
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
        self.cmd("docker", "network", "create", self.name)
        self.callback(self.cmd, "docker", "network", "rm", self.name, check=False)
        pwd = secrets.token_hex(18)
        self.env["POSTGRES_PASSWORD"] = pwd
        self.cmd(
            "docker",
            "run",
            "-d",
            "--rm",
            "--network",
            self.name,
            "--name",
            self.name,
            "-e",
            "POSTGRES_PASSWORD",
            "-p",
            "127.0.0.1::5432",
            POSTGRES_IMAGE,
            *self.postgres_settings(),
            "-c",
            "max_connections=250",
            "-c",
            "track_commit_timestamp=on",
            "-c",
            "track_functions=pl",
        )
        self.callback(self.cmd, "docker", "stop", "-t", "2", self.name, check=False)
        port = self.cmd("docker", "port", self.name, "5432").split(":")[-1]
        host = self.cmd(
            "docker",
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            self.name,
        )
        self.dsn = f"postgresql://postgres:{pwd}@127.0.0.1:{port}/postgres"
        self.env["QUEUECUMBER_LISTEN_DSN"] = (
            f"postgresql://postgres:{pwd}@{host}/postgres"
        )

        def ready() -> bool:
            try:
                self.db = self.enter_context(self.connection())
            except Exception:  # noqa: BLE001 - retry while Postgres starts
                return False
            return True

        wait(ready)
        self.db.execute("create extension pg_stat_statements with schema public")
        self.runner = [
            "docker",
            "run",
            "--rm",
            "--network",
            self.name,
            "-e",
            "QUEUECUMBER_LISTEN_DSN",
            "-e",
            "QUEUECUMBER_APP",
            self.image,
        ]
        self.cmd(*self.runner, "queuecumber", "db", "migrate")
        self.db.execute(self.cmd(*self.runner, "queuecumber", "db", "sql", "roles"))
        worker = secrets.token_hex(18)
        self.db.execute(
            f"create role runner login password '{worker}' in role qc_worker",
        )
        self.env["WORKER_DSN"] = f"postgresql://runner:{worker}@{host}/postgres"
        self.callback(self.snapshot)

    def cli(self, *args: str) -> str:
        """Run rollout.py inside the runtime container via a read-only bind mount."""
        rollout_script = (
            Path(__file__).resolve().parents[1] / "tests/control/rollout.py"
        )
        return self.cmd(
            "docker",
            "run",
            "--rm",
            "--network",
            self.name,
            "-v",
            f"{rollout_script}:/app/rollout.py:ro",
            "-e",
            "QUEUECUMBER_LISTEN_DSN",
            "-e",
            "QUEUECUMBER_APP",
            self.image,
            "python",
            "/app/rollout.py",
            *args,
        ).splitlines()[-1]

    def compose(self, build: str, *args: str, **kw: Unpack[_CommandOptions]) -> str:
        """Run Compose including BENCH_COMPOSE_OVERRIDE and per-trial overrides."""
        self.env["QC_BUILD"] = build
        files = ["-f", str(self.compose_file)]
        files.extend(compose_override_args())
        for extra_file in self._extra_compose_files:
            files.extend(["-f", extra_file])
        return self.cmd(
            "docker",
            "compose",
            "-p",
            self.name + build,
            *files,
            *args,
            **kw,
        )

    def host_info(self) -> dict[str, Any]:
        """Collect host CPU and container runtime info without breaking on Podman."""
        raw = self.cmd(
            "docker",
            "info",
            "--format",
            "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}",
            check=False,
        )
        ncpu = parse_docker_ncpu(raw)
        if ncpu == (os.cpu_count() or 1) and ("Error:" in raw or not raw.strip()):
            json_raw = self.cmd("docker", "info", "--format", "json", check=False)
            ncpu = parse_docker_ncpu(json_raw)
        version = self.cmd("docker", "--version", check=False)
        return {
            "ncpu": ncpu,
            "docker_version": version,
            "db_version": self.one("show server_version"),
            "host_python": sys.version.split()[0],
            "compose_override": os.environ.get("BENCH_COMPOSE_OVERRIDE") or "",
        }

    def start_workers(
        self,
        *,
        replicas: int,
        pools: dict[str, int],
        cpus: float | None = None,
        cpuset: str | None = None,
    ) -> list[str]:
        """Start worker replicas with optional CPU limit/pinning overrides."""
        self.env["QUEUECUMBER_POOLS"] = json.dumps(pools)
        if cpus is not None or cpuset is not None:
            worker_cfg: dict[str, Any] = {}
            if cpus is not None:
                worker_cfg["cpus"] = cpus
            if cpuset is not None:
                worker_cfg["cpuset"] = cpuset
            override = self.path / f"worker-override-{uuid4().hex[:6]}.json"
            override.write_text(json.dumps({"services": {"worker": worker_cfg}}))
            self._extra_compose_files.append(str(override.resolve()))
        self.up("a", n=replicas)
        self.activate("a", 1)
        workers = self.compose("a", "ps", "-q", "worker").split()
        if len(workers) != replicas:
            msg = f"Expected {replicas} worker containers, got {len(workers)}"
            raise ValueError(msg)
        return workers

    def memory_sample(self, workers: list[str]) -> dict[str, Any]:
        """Measure swap-inclusive memory across all worker containers."""

        def read_one(worker: str) -> tuple[str, dict[str, int | None]]:
            raw = self.cmd(
                "docker",
                "exec",
                worker,
                "sh",
                "-c",
                "grep -H -E '^(VmRSS|VmSwap):' /proc/[0-9]*/status 2>/dev/null; "
                "grep -H . /sys/fs/cgroup/memory.current "
                "/sys/fs/cgroup/memory.swap.current 2>/dev/null",
                check=False,
            )
            by_pid: dict[str, list[str]] = {}
            counters = {}
            for line in raw.splitlines():
                path, sep, content = line.partition(":")
                if sep and path.startswith("/proc/"):
                    by_pid.setdefault(path, []).append(content)
                elif sep and path.startswith("/sys/fs/cgroup/"):
                    counters[Path(path).name] = content
            return worker, aggregate_memory(
                ("\n".join(lines) for lines in by_pid.values()),
                counters.get("memory.current"),
                counters.get("memory.swap.current"),
            )

        with ThreadPoolExecutor(max_workers=max(1, len(workers))) as pool:
            per_worker = dict(pool.map(read_one, workers))

        total = {
            key: complete_sum(m[key] for m in per_worker.values())
            for key in (
                "rss_kib",
                "swap_kib",
                "total_kib",
                "cgroup_current_bytes",
                "cgroup_swap_bytes",
                "cgroup_total_bytes",
            )
        }
        return total | {"workers": per_worker}

    def worker_cpu_usec(self, workers: list[str]) -> int | None:
        """Read cgroup v2 cumulative worker CPU including supervisor overhead."""

        def usage(worker: str) -> int | None:
            return cgroup_cpu_usec(self, worker)

        with ThreadPoolExecutor(max_workers=8) as pool:
            return complete_sum(pool.map(usage, workers))

    @contextmanager
    def track_memory(self, workers: list[str]) -> Generator[dict[str, Any]]:
        """Retain the largest simultaneous RSS + swap snapshot during a burst."""
        stop = Event()
        peak = {**self.memory_sample(workers), "samples": 1}

        def sample() -> None:
            # docker exec probes share the worker CPU quota. Keep the initial
            # sample outside the timed interval and limit subsequent probes.
            while not stop.wait(0.25):
                snapshot = self.memory_sample(workers)
                key = "total_kib"
                if snapshot[key] is None and peak[key] is None:
                    key = "rss_kib"
                value = snapshot[key]
                if value is not None and (peak[key] is None or value > peak[key]):
                    peak.update(snapshot)
                peak["samples"] += 1

        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(sample)
            try:
                yield peak
            finally:
                stop.set()
                task.result()

    def check_heartbeats(self, expected_replicas: int) -> dict[str, Any]:
        """Verify all expected worker sessions remain active, ready, and unexpired."""
        rows = self.db.execute(
            """
            select id::text, active, ready, mode,
                   extract(epoch from (expires_at - clock_timestamp()))::float,
                   extract(epoch from (clock_timestamp()
                       - coalesce(sampled_at, registered_at)))::float
            from worker_sessions
            where build='a'
            """,
        ).fetchall()
        healthy = len(rows) == expected_replicas and all(
            active and ready and mode == "SERVING" and ttl > 0
            for _, active, ready, mode, ttl, _ in rows
        )
        return {
            "healthy": healthy,
            "sessions": len(rows),
            "expected": expected_replicas,
            "min_ttl_s": round(min((r[4] for r in rows), default=0.0), 3),
            "max_heartbeat_age_s": round(max((r[5] for r in rows), default=0.0), 3),
        }

    def wait_drained(self, tenant: str, timeout: float = DEFAULT_TIMEOUT) -> None:
        """Wait until every submitted run for tenant has closed."""
        wait(
            lambda: (
                not self.one(
                    "select exists("
                    "select from runs where tenant=%s and closed_at is null)",
                    tenant,
                )
            ),
            seconds=timeout,
            interval=0.02,
        )

    def submit_batch(self, tenant: str, workflow: str, payload: object, n: int) -> None:
        """Submit n workflow runs in one SQL batch."""
        self.db.execute(SUBMIT_JSON, (tenant, workflow, json.dumps(payload), n))

    def collect_cpu_run(
        self,
        tenant: str,
        count: int,
        workload: WorkloadSpec,
        workers: list[str],
        pools: dict[str, int],
    ) -> dict[str, Any]:
        """Collect verified CPU outputs, latencies, PID balance, and SQL counters."""
        rows = self.db.execute(
            """
            select r.run_id::text, r.status,
                   (select count(*) from history h
                    where h.run_id=r.run_id and h.data->>'event'='WorkflowSucceeded'),
                   r.result
            from runs r
            where r.tenant=%s
            order by r.run_id
            """,
            (tenant,),
        ).fetchall()
        verified = verify_cpu_outputs(
            rows,
            count,
            workload.expected_cuts,
            workload.expected_total,
        )
        # Disambiguate PIDs across replicas (containers share PID namespaces
        # where isolated executors commonly receive the same PID).
        if len(workers) > 1:
            ns_rows = self.db.execute(
                """
                select left(a.session_id::text, 8) || ':' || (r.result->>'pid'),
                       count(*)
                from runs r
                join attempts a on a.run_id=r.run_id and a.state='DONE'
                join commands c on c.command_id=a.command_id and c.pool='isolated'
                where r.tenant=%s
                group by 1
                order by 1
                """,
                (tenant,),
            ).fetchall()
            ns_counts = {str(key): int(val) for key, val in ns_rows}
            verified["pid_counts"] = ns_counts
            verified["pid_balance"] = pid_balance(ns_counts)
        lat_rows = self.db.execute(
            """
            select 1000 * extract(epoch from r.closed_at
                - pg_xact_commit_timestamp(h.xmin))::float
            from runs r join history h on h.run_id=r.run_id and h.seq=1
            where r.tenant=%s
            """,
            (tenant,),
        ).fetchall()
        latencies = [float(r[0]) for r in lat_rows if r[0] is not None]
        dist = [
            row[0]
            for row in self.db.execute(
                """
                select count(a.attempt_id) from worker_sessions w left join
                (attempts a join runs r using(run_id)
                 join commands c on c.command_id=a.command_id)
                on a.session_id=w.id and r.tenant=%s
                   and a.state='DONE' and c.pool='isolated'
                where w.build='a'
                group by w.id order by 1
                """,
                (tenant,),
            )
        ]
        pending = self.one("select count(*) from attempts where state <> 'DONE'")
        if len(dist) != len(workers) or sum(dist) != count or pending:
            msg = f"Incomplete attempts in {tenant}: dist={dist}, pending={pending}"
            raise ValueError(msg)
        return verified | {
            "latency_ms": latency_summary(latencies),
            "attempts_per_worker": dist,
            "replica_fairness": distribution_fairness(dist),
            "peak_slots_per_worker": peak_slots(self, tenant, pools),
        }

    def run_cpu_burst(self, spec: BurstSpec) -> dict[str, Any]:
        """Execute a bounded-window CPU burst and collect full scaling telemetry."""
        payload = asdict(spec.workload.job)
        if spec.warmup > 0:
            warm_tenant = f"{spec.tenant}-warm"
            self.submit_batch(warm_tenant, "cloud.cpu_scale.v1", payload, spec.warmup)
            self.wait_drained(warm_tenant)
        before_cpu = cpu(self, spec.workers)
        self.one("select public.pg_stat_statements_reset()")
        sent = 0
        group = min(DEFAULT_GROUP, spec.window, spec.count)
        with self.track_memory(spec.workers) as mem:
            before_usec = self.worker_cpu_usec(spec.workers)
            start = time.monotonic()
            while sent < spec.count:
                active = self.one(
                    "select count(*) from runs where tenant=%s and closed_at is null",
                    spec.tenant,
                )
                if active + group <= spec.window:
                    batch = min(group, spec.count - sent)
                    self.submit_batch(spec.tenant, "cloud.cpu_scale.v1", payload, batch)
                    sent += batch
                else:
                    time.sleep(0.005)
            self.wait_drained(spec.tenant)
            elapsed_s = time.monotonic() - start
            after_usec = self.worker_cpu_usec(spec.workers)
        statements = self.db.execute(STATEMENTS).fetchall()
        after_cpu = cpu(self, spec.workers)
        collected = self.collect_cpu_run(
            spec.tenant,
            spec.count,
            spec.workload,
            spec.workers,
            spec.pools,
        )
        return collected | {
            "runs": spec.count,
            "window": spec.window,
            "wall_seconds": round(elapsed_s, 4),
            "runs_s": round(spec.count / elapsed_s, 3),
            "parallel_ratio": parallel_ratio(elapsed_s * 1000, collected["sum_cpu_ms"]),
            "worker_cpu_ms": cpu_delta_ms(before_usec, after_usec),
            "cpu_ms_per_run": cpu_costs(before_cpu, after_cpu, spec.count),
            "peak_memory": mem,
            "top_statements": statements[:10],
        }


def _docker_cmd(*args: str, check: bool = True, timeout: float = 120) -> str:
    res = subprocess.run(  # noqa: S603
        ["docker", *args],  # noqa: S607
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout,
    )
    if check and res.returncode:
        msg = f"docker {' '.join(args)} failed: {res.stdout[-800:]}"
        raise RuntimeError(msg)
    return res.stdout.strip()


def _wait_tcp(host: str, port: int, timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.5)
    msg = f"Timed out waiting for TCP {host}:{port}"
    raise TimeoutError(msg)


@dataclass(frozen=True)
class VerticalSpec:
    """Parameters for the single-container vertical scaling sweep."""

    slots_list: list[int]
    workflow_modes: list[str]
    count_per_slot: int
    min_count: int
    use_cpu_limit: bool


def summarize_vertical(rows: list[dict[str, Any]]) -> None:
    """Use the median one-slot rate within a workflow mode as the baseline."""
    rates: dict[int, list[float]] = {}
    for row in rows:
        rates.setdefault(row["isolated_slots"], []).append(row["runs_s"])
    baseline = statistics.median(rates[1]) if 1 in rates else None
    for row in rows:
        slots = row["isolated_slots"]
        samples = rates[slots]
        row["runs_s_spread"] = {
            "min": min(samples),
            "median": statistics.median(samples),
            "max": max(samples),
        }
        if baseline:
            row.update(scaling_metrics(baseline, row["runs_s"], slots))
        else:
            row.update(speedup=None, efficiency=None)


def run_vertical_scenario(
    ctx: ScenarioContext,
    spec: VerticalSpec,
) -> list[dict[str, Any]]:
    """Run vertical scaling inside one worker container across isolated slot counts."""
    results: list[dict[str, Any]] = []
    host_cpus = os.cpu_count() or 1
    for wf_mode in spec.workflow_modes:
        trials = []
        try:
            for index, iso_slots in enumerate(spec.slots_list):
                wf_slots = 1 if wf_mode == "1" else min(iso_slots, 4)
                pools = {
                    "workflow": wf_slots,
                    "async_io": 1,
                    "isolated": iso_slots,
                }
                cpus = float(min(iso_slots, host_cpus)) if spec.use_cpu_limit else None
                count = max(spec.min_count, spec.count_per_slot * iso_slots)
                window = max(iso_slots * 2, wf_slots)
                trial_dir = ctx.out_dir / f"vertical-wf{wf_mode}-iso{iso_slots}"
                if iso_slots in spec.slots_list[:index]:
                    trial_dir = trial_dir.with_name(
                        f"{trial_dir.name}-trial{index + 1}",
                    )
                with ScalingLab(image=ctx.image, report_dir=trial_dir) as lab:
                    host = lab.host_info()
                    workers = lab.start_workers(replicas=1, pools=pools, cpus=cpus)
                    row = lab.run_cpu_burst(
                        BurstSpec(
                            tenant=f"v-{wf_mode}-{iso_slots}",
                            workers=workers,
                            pools=pools,
                            workload=ctx.workload,
                            count=count,
                            window=window,
                            warmup=max(1, iso_slots),
                        ),
                    )
                    row.update(
                        {
                            "scenario": "vertical",
                            "workflow_mode": wf_mode,
                            "workflow_slots": wf_slots,
                            "isolated_slots": iso_slots,
                            "cpu_limit": cpus,
                            "host": host,
                        },
                    )
                    trials.append((lab, row))
        finally:
            summarize_vertical([row for _, row in trials])
            for lab, row in trials:
                record(lab, "scaling.jsonl", row)
                results.append(row)
    return results


def run_horizontal_scenario(
    ctx: ScenarioContext,
    *,
    topologies: list[str],
    count: int,
) -> list[dict[str, Any]]:
    """Compare replica layouts (e.g. 1x8 vs 2x4 vs 4x2) on shared PostgreSQL."""
    results: list[dict[str, Any]] = []
    for spec in topologies:
        replicas, iso_slots = parse_topology(spec)
        total_slots = replicas * iso_slots
        pools = {
            "workflow": min(iso_slots, 4),
            "async_io": 1,
            "isolated": iso_slots,
        }
        trial_dir = ctx.out_dir / f"horizontal-{spec}"
        with ScalingLab(image=ctx.image, report_dir=trial_dir) as lab:
            workers = lab.start_workers(replicas=replicas, pools=pools)
            row = lab.run_cpu_burst(
                BurstSpec(
                    tenant=f"h-{spec}",
                    workers=workers,
                    pools=pools,
                    workload=ctx.workload,
                    count=count,
                    window=total_slots * 2,
                    warmup=total_slots,
                ),
            )
            row.update(
                {
                    "scenario": "horizontal",
                    "topology": spec,
                    "replicas": replicas,
                    "isolated_per_replica": iso_slots,
                    "total_isolated_slots": total_slots,
                },
            )
            record(lab, "scaling.jsonl", row)
            results.append(row)
    return results


def mixed_metrics(
    rows: list[tuple[str, str, float | None, float | None]],
    cpu_count: int,
    io_count: int,
) -> dict[str, Any]:
    """Split I/O at the last CPU workflow close using the journal clock."""
    windows: dict[str, list[tuple[float, float]]] = {"mix-cpu": [], "mix-io": []}
    for tenant, status, start, end in rows:
        if status != "SUCCEEDED" or start is None or end is None or end <= start:
            msg = "Invalid mixed workflow result or timestamps"
            raise ValueError(msg)
        windows[tenant].append((start, end))
    cpu, io = windows["mix-cpu"], windows["mix-io"]
    if not cpu or not io or len(cpu) != cpu_count or len(io) != io_count:
        msg = "Incomplete mixed workflow results"
        raise ValueError(msg)
    cpu_start = min(t for t, _ in cpu)
    cpu_end = max(t for _, t in cpu)
    cpu_seconds = cpu_end - cpu_start
    io_seconds = max(t for _, t in io) - min(t for t, _ in io)
    groups: dict[str, list[float]] = {"during": [], "crossing": [], "after": []}
    for start, end in io:
        if start < cpu_start:
            msg = "Unexpected I/O submission before the mixed CPU batch"
            raise ValueError(msg)
        if start >= cpu_end:
            group = "after"
        elif end > cpu_end:
            group = "crossing"
        else:
            group = "during"
        groups[group].append((end - start) * 1000)
    return {
        "cpu_runs": cpu_count,
        "cpu_window_s": cpu_seconds,
        "cpu_runs_s": round(cpu_count / cpu_seconds, 3),
        "io_runs": io_count,
        "io_window_s": io_seconds,
        "io_runs_s": round(io_count / io_seconds, 3),
        "io_by_cpu_window": {
            name: {"runs": len(times), "latency_ms": latency_summary(times)}
            for name, times in groups.items()
        },
    }


def run_mixed_scenario(
    ctx: ScenarioContext,
    *,
    isolated_slots: int,
    cpu_count: int,
    io_count: int,
    io_delay_ms: int,
) -> dict[str, Any]:
    """Measure I/O latency and heartbeats alongside a finite CPU batch."""
    pools = {
        "workflow": min(isolated_slots, 4),
        "async_io": 2,
        "isolated": isolated_slots,
    }
    trial_dir = ctx.out_dir / "mixed"
    with ScalingLab(image=ctx.image, report_dir=trial_dir) as lab:
        workers = lab.start_workers(replicas=1, pools=pools)
        payload = asdict(ctx.workload.job)
        lab.submit_batch("mix-warm", "cloud.cpu_scale.v1", payload, isolated_slots)
        lab.submit_batch("mix-warm-io", "cloud.io_scale.v1", io_delay_ms, 2)
        lab.wait_drained("mix-warm")
        lab.wait_drained("mix-warm-io")

        hb_samples: list[dict[str, Any]] = []
        with lab.track_memory(workers) as mem:
            before_usec = lab.worker_cpu_usec(workers)
            lab.submit_batch("mix-cpu", "cloud.cpu_scale.v1", payload, cpu_count)
            io_sent = 0
            io_group = 2
            while io_sent < io_count:
                io_active = lab.one(
                    "select count(*) from runs where tenant='mix-io' "
                    "and closed_at is null",
                )
                if io_active + io_group <= MIXED_IO_WINDOW:
                    batch = min(io_group, io_count - io_sent)
                    lab.submit_batch("mix-io", "cloud.io_scale.v1", io_delay_ms, batch)
                    io_sent += batch
                hb_samples.append(lab.check_heartbeats(1))
                time.sleep(0.02)
            lab.wait_drained("mix-io")
            lab.wait_drained("mix-cpu")
            after_usec = lab.worker_cpu_usec(workers)
        hb_samples.append(lab.check_heartbeats(1))

        timing = lab.db.execute(
            """
            select r.tenant, r.status,
                   extract(epoch from pg_xact_commit_timestamp(h.xmin))::float8,
                   extract(epoch from r.closed_at)::float8
            from runs r join history h on h.run_id=r.run_id and h.seq=1
            where r.tenant in ('mix-cpu', 'mix-io')
            """,
        ).fetchall()
        cpu_verified = lab.collect_cpu_run(
            "mix-cpu",
            cpu_count,
            ctx.workload,
            workers,
            pools,
        )
        result = {
            "scenario": "mixed",
            "isolated_slots": isolated_slots,
            "io_delay_ms": io_delay_ms,
            **mixed_metrics(timing, cpu_count, io_count),
            "cpu_pid_balance": cpu_verified["pid_balance"],
            "heartbeats_healthy": all(s["healthy"] for s in hb_samples),
            "max_heartbeat_age_s": max(
                (s["max_heartbeat_age_s"] for s in hb_samples),
                default=0.0,
            ),
            "min_lease_ttl_s": min((s["min_ttl_s"] for s in hb_samples), default=0.0),
            "peak_memory": mem,
            "worker_cpu_ms": cpu_delta_ms(before_usec, after_usec),
            "sum_cpu_ms": cpu_verified["sum_cpu_ms"],
        }
        record(lab, "scaling.jsonl", result)
        return result


def run_cross_engine_scenario(
    ctx: ScenarioContext,
    *,
    cores_list: list[int],
    count: int,
) -> list[dict[str, Any]]:
    """Compare Queuecumber isolated slots against Temporal on PostgreSQL 15."""
    results: list[dict[str, Any]] = []
    for cores in cores_list:
        pools = {
            "workflow": min(cores, 4),
            "async_io": 1,
            "isolated": cores,
        }
        trial_dir = ctx.out_dir / f"cross-qc-{cores}"
        with ScalingLab(image=ctx.image, report_dir=trial_dir) as lab:
            workers = lab.start_workers(replicas=1, pools=pools)
            row = lab.run_cpu_burst(
                BurstSpec(
                    tenant=f"x-qc-{cores}",
                    workers=workers,
                    pools=pools,
                    workload=ctx.workload,
                    count=count,
                    window=max(cores * 2, 4),
                    warmup=cores,
                ),
            )
            row.update(
                {
                    "scenario": "cross-engine",
                    "engine": "queuecumber",
                    "memory_scope": {
                        "peak_memory": "worker processes, baseline and burst samples",
                    },
                    "mode": "isolated",
                    "cores": cores,
                },
            )
            record(lab, "scaling.jsonl", row)
            results.append(row)

    results.extend(
        _run_temporal_suite(
            ctx,
            cores_list=cores_list,
            count=count,
        ),
    )
    return results


def temporal_snapshot(
    row: dict[str, Any],
    server: dict[str, int | None],
    database: dict[str, int | None],
) -> dict[str, Any]:
    """Keep non-simultaneous snapshots separate from sampled worker peaks."""
    return row | {
        "scenario": "cross-engine",
        "server_memory": server,
        "db_memory": database,
        "memory_scope": {
            "worker_memory": "runner and activity processes, after batch",
            "server_memory": "Temporal server cgroup, after runner exit",
            "db_memory": "PostgreSQL cgroup, after runner exit",
        },
    }


def _run_temporal_suite(
    ctx: ScenarioContext,
    *,
    cores_list: list[int],
    count: int,
) -> list[dict[str, Any]]:
    net = f"qctemp{uuid4().hex[:10]}"
    db_name = f"{net}-db"
    server_name = f"{net}-srv"
    pwd = secrets.token_hex(16)
    with ExitStack() as stack:
        _docker_cmd("network", "create", net)
        stack.callback(_docker_cmd, "network", "rm", net, check=False)
        _docker_cmd(
            "run",
            "-d",
            "--rm",
            "--network",
            net,
            "--name",
            db_name,
            "-e",
            f"POSTGRES_PASSWORD={pwd}",
            POSTGRES_IMAGE,
        )
        stack.callback(_docker_cmd, "stop", "-t", "2", db_name, check=False)
        wait(
            lambda: (
                "accepting connections"
                in _docker_cmd(
                    "exec",
                    db_name,
                    "pg_isready",
                    "-U",
                    "postgres",
                    check=False,
                )
            ),
            seconds=60,
            interval=0.5,
        )
        _docker_cmd(
            "run",
            "-d",
            "--rm",
            "--network",
            net,
            "--name",
            server_name,
            "-e",
            "DB=postgres12",
            "-e",
            "DB_PORT=5432",
            "-e",
            "POSTGRES_USER=postgres",
            "-e",
            f"POSTGRES_PWD={pwd}",
            "-e",
            f"POSTGRES_SEEDS={db_name}",
            "-p",
            "127.0.0.1::7233",
            TEMPORAL_IMAGE,
        )
        stack.callback(_docker_cmd, "stop", "-t", "5", server_name, check=False)
        server_ip = _docker_cmd(
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            server_name,
        )
        port = int(_docker_cmd("port", server_name, "7233").split(":")[-1])
        _wait_tcp("127.0.0.1", port, timeout=120)
        wait(
            lambda: (
                "SERVING"
                in _docker_cmd(
                    "exec",
                    server_name,
                    "temporal",
                    "operator",
                    "cluster",
                    "health",
                    "--address",
                    f"{server_ip}:7233",
                    check=False,
                )
            ),
            seconds=120,
            interval=1.0,
        )
        wait(
            lambda: (
                "NamespaceInfo.Name"
                in _docker_cmd(
                    "exec",
                    server_name,
                    "temporal",
                    "operator",
                    "namespace",
                    "describe",
                    "--namespace",
                    "default",
                    "--address",
                    f"{server_ip}:7233",
                    check=False,
                )
                or "default"
                in _docker_cmd(
                    "exec",
                    server_name,
                    "temporal",
                    "operator",
                    "namespace",
                    "list",
                    "--address",
                    f"{server_ip}:7233",
                    check=False,
                )
            ),
            seconds=60,
            interval=1.0,
        )
        uv = shutil.which("uv")
        if uv is None:
            msg = "uv is required to run bench/scaling_temporal.py"
            raise FileNotFoundError(msg)
        env = os.environ | {"PYTHONPATH": f"{Path.cwd() / 'python'}:{Path.cwd()}"}

        def container_mem(name: str) -> dict[str, int | None]:
            cg_cur = _docker_cmd(
                "exec",
                name,
                "cat",
                "/sys/fs/cgroup/memory.current",
                check=False,
            )
            cg_swap = _docker_cmd(
                "exec",
                name,
                "cat",
                "/sys/fs/cgroup/memory.swap.current",
                check=False,
            )
            counters = parse_cgroup_memory(cg_cur, cg_swap)
            total = counters.pop("total_bytes")
            return counters | {
                "total_kib": total // 1024 if total is not None else None,
            }

        results: list[dict[str, Any]] = []
        for mode in ("single_async", "process_pool"):
            for cores in cores_list:
                out_file = ctx.out_dir / f"temporal-{mode}-{cores}.json"
                subprocess.run(  # noqa: S603
                    [
                        uv,
                        "run",
                        "--no-project",
                        "--with",
                        TEMPORAL_SDK_SPEC,
                        "--python",
                        sys.executable,
                        "python",
                        "-m",
                        "bench.scaling_temporal",
                        "--target",
                        f"127.0.0.1:{port}",
                        "--modes",
                        mode,
                        "--cores",
                        str(cores),
                        "--count",
                        str(count),
                        "--warmup",
                        str(max(2, cores)),
                        "--job-json",
                        json.dumps(asdict(ctx.workload.job)),
                        "--expected-json",
                        json.dumps(
                            {
                                "cuts": ctx.workload.expected_cuts,
                                "total": ctx.workload.expected_total,
                            },
                        ),
                        "--output",
                        str(out_file),
                    ],
                    check=True,
                    env=env,
                    timeout=600,
                )
                server_mem = container_mem(server_name)
                db_mem = container_mem(db_name)
                results.extend(
                    temporal_snapshot(row, server_mem, db_mem)
                    for row in json.loads(out_file.read_text())
                )
        return results


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scenario",
        nargs="+",
        choices=("vertical", "horizontal", "mixed", "cross-engine", "all"),
        default=["all"],
    )
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--target-ms", type=float, default=25.0)
    parser.add_argument("--repeats", type=int)
    parser.add_argument(
        "--isolated-slots",
        type=int,
        nargs="+",
        help="Repeat slots for rate spread. Include 1 for speedup and efficiency.",
    )
    parser.add_argument(
        "--workflow-modes",
        choices=("1", "auto"),
        nargs="+",
        default=["1", "auto"],
    )
    parser.add_argument("--topologies", nargs="+")
    parser.add_argument("--cross-cores", type=int, nargs="+")
    parser.add_argument("--no-cpu-limit", action="store_true")
    parser.add_argument("--output-dir", type=Path)
    return parser.parse_args()


def main() -> None:
    """Run requested scaling scenarios and emit JSON report + text summary."""
    args = _parse_args()
    scenarios = (
        ["vertical", "horizontal", "mixed", "cross-engine"]
        if "all" in args.scenario
        else args.scenario
    )
    out_dir = args.output_dir or Path("reports") / f"scaling-{uuid4().hex[:10]}"
    out_dir.mkdir(parents=True, exist_ok=True)
    job, expected_cuts, expected_total = build_cpu_job(
        args.target_ms,
        repeats=args.repeats,
    )
    workload = WorkloadSpec(job, expected_cuts, expected_total)
    slots_list = args.isolated_slots or ([1, 2] if args.smoke else [1, 2, 4, 8])
    workflow_modes = (
        ["auto"]
        if args.smoke and args.workflow_modes == ["1", "auto"]
        else args.workflow_modes
    )
    topologies = args.topologies or (
        ["1x2", "2x1"] if args.smoke else ["1x8", "2x4", "4x2"]
    )
    cross_cores = args.cross_cores or ([1, 2] if args.smoke else [1, 2, 4])

    image = f"qcscaling-{uuid4().hex[:10]}:runtime"
    build_runtime_image(image)
    ctx = ScenarioContext(image=image, workload=workload, out_dir=out_dir)
    report: dict[str, Any] = {
        "output_dir": str(out_dir),
        "smoke": args.smoke,
        "job": asdict(job),
        "expected_total": expected_total,
    }
    try:
        if "vertical" in scenarios:
            report["vertical"] = run_vertical_scenario(
                ctx,
                VerticalSpec(
                    slots_list=slots_list,
                    workflow_modes=workflow_modes,
                    count_per_slot=4 if args.smoke else 12,
                    min_count=6 if args.smoke else 24,
                    use_cpu_limit=not args.no_cpu_limit,
                ),
            )
        if "horizontal" in scenarios:
            report["horizontal"] = run_horizontal_scenario(
                ctx,
                topologies=topologies,
                count=8 if args.smoke else 64,
            )
        if "mixed" in scenarios:
            report["mixed"] = run_mixed_scenario(
                ctx,
                isolated_slots=2 if args.smoke else 4,
                cpu_count=8 if args.smoke else 40,
                io_count=6 if args.smoke else 40,
                io_delay_ms=IO_DELAY_MS,
            )
        if "cross-engine" in scenarios:
            report["cross_engine"] = run_cross_engine_scenario(
                ctx,
                cores_list=cross_cores,
                count=8 if args.smoke else 32,
            )
    finally:
        remove_image(image)
        summary_path = out_dir / "summary.json"
        summary_path.write_text(json.dumps(report, indent=2, default=str))
    sys.stdout.write(_format_summary(report) + "\n")


if __name__ == "__main__":
    main()
