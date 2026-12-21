# SPDX-FileCopyrightText: Queuecumber contributors

"""Sample host process-tree RSS and container memory per benchmark engine."""

from __future__ import annotations

import asyncio
import re
import shutil
import subprocess
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

_MEM_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)\s*$")
_UNITS = {
    "B": 1,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
    "TIB": 1024**4,
}
_MIB = 1024 * 1024
_POLL_SECONDS = 0.5
_SWAP_PATHS: dict[str, Path | None] = {}


def parse_mem_bytes(text: str) -> int:
    """Parse the used-memory side of a `docker stats` MemUsage string."""
    used = text.split("/", 1)[0].strip()
    match = _MEM_RE.match(used)
    if not match:
        msg = f"Unrecognized memory usage string: {text!r}"
        raise ValueError(msg)
    amount = float(match.group(1))
    unit = match.group(2).upper()
    if unit not in _UNITS:
        msg = f"Unsupported memory unit {match.group(2)!r} in {text!r}"
        raise ValueError(msg)
    return round(amount * _UNITS[unit])


def _read_rss_bytes(pid: int) -> int:
    rss_kb = 0
    swap_kb = 0
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss_kb = int(line.split()[1])
            elif line.startswith("VmSwap:"):
                swap_kb = int(line.split()[1])
    except (
        FileNotFoundError,
        ProcessLookupError,
        PermissionError,
        IndexError,
        ValueError,
    ):
        return 0
    return (rss_kb + swap_kb) * 1024


def process_tree_rss_bytes(root_pid: int) -> int:
    """Sum VmRSS + VmSwap across `root_pid` and all running descendants."""
    children: dict[int, list[int]] = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            _, _, rest = stat.rpartition(")")
            fields = rest.split()
            pid = int(entry.name)
            ppid = int(fields[1])
        except (
            FileNotFoundError,
            ProcessLookupError,
            PermissionError,
            IndexError,
            ValueError,
        ):
            continue
        children.setdefault(ppid, []).append(pid)
    total = 0
    visited: set[int] = set()
    queue = deque([root_pid])
    while queue:
        pid = queue.popleft()
        if pid in visited:
            continue
        visited.add(pid)
        total += _read_rss_bytes(pid)
        queue.extend(children.get(pid, ()))
    return total


def _container_swap_bytes(docker_bin: str, cid: str) -> int:
    if cid not in _SWAP_PATHS:
        swap_path: Path | None = None
        try:
            # Container IDs are resolved locally by the launcher from compose ps.
            pid_text = subprocess.check_output(  # noqa: S603
                [docker_bin, "inspect", "--format", "{{.State.Pid}}", cid],
                text=True,
                timeout=5,
            ).strip()
            pid = int(pid_text)
            for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
                if line.startswith("0::"):
                    rel = line.removeprefix("0::").strip().lstrip("/")
                    candidate = Path("/sys/fs/cgroup") / rel / "memory.swap.current"
                    if candidate.exists():
                        swap_path = candidate
                    break
        except OSError, subprocess.SubprocessError, ValueError:
            swap_path = None
        _SWAP_PATHS[cid] = swap_path
    path = _SWAP_PATHS[cid]
    if path is None:
        return 0
    try:
        return int(path.read_text().strip())
    except OSError, ValueError:
        return 0


def container_mem_bytes(containers: dict[str, str]) -> dict[str, int]:
    """Read current memory usage (including cgroup v2 swap) for container IDs."""
    if not containers:
        return {}
    docker_bin = shutil.which("docker") or "docker"
    cids = list(containers.values())
    # Container IDs are resolved locally by the launcher from `docker compose ps`.
    raw = subprocess.check_output(  # noqa: S603
        [
            docker_bin,
            "stats",
            "--no-stream",
            "--format",
            "{{.ID}}\t{{.MemUsage}}",
            *cids,
        ],
        text=True,
        timeout=15,
    )
    by_id: dict[str, int] = {}
    for line in raw.splitlines():
        cid, sep, usage = line.partition("\t")
        if sep:
            by_id[cid.strip()] = parse_mem_bytes(usage)
    result: dict[str, int] = {}
    for name, full_id in containers.items():
        for short_id, used in by_id.items():
            if full_id.startswith(short_id) or short_id.startswith(full_id):
                result[name] = used + _container_swap_bytes(docker_bin, full_id)
                break
    return result


def _engine_targets(
    engine: str,
    containers: dict[str, str],
    pids: dict[str, int | None],
) -> tuple[dict[str, str], dict[str, int]]:
    selected_containers: dict[str, str] = {}
    selected_pids: dict[str, int] = {}

    def add_container(name: str) -> None:
        if cid := containers.get(name):
            selected_containers[name] = cid

    def add_pid(name: str) -> None:
        if (pid := pids.get(name)) is not None:
            selected_pids[name] = pid

    if engine == "prefect_warm":
        add_pid("prefect_server")
        add_container("prefect_db")
    elif engine == "prefect":
        add_pid("prefect_server")
        add_pid("prefect_worker")
        add_container("prefect_db")
    elif engine == "queuecumber":
        add_container("worker")
        add_container("journal")
    elif engine == "temporal":
        add_pid("temporal_worker")
        add_container("temporal")
        add_container("temporal_db")
    return selected_containers, selected_pids


def sample_engine(
    engine: str,
    *,
    containers: dict[str, str],
    pids: dict[str, int | None],
) -> dict[str, int]:
    """Capture one memory snapshot (bytes) for an engine and the shared API."""
    c_targets, p_targets = _engine_targets(engine, containers, pids)
    sample = container_mem_bytes(c_targets)
    for name, pid in p_targets.items():
        sample[name] = process_tree_rss_bytes(pid)
    api_pid = pids.get("api")
    if api_pid is not None:
        sample["api"] = process_tree_rss_bytes(api_pid)
    return sample


def summarize_memory(samples: list[dict[str, int]]) -> dict[str, object]:
    """Convert raw byte snapshots into peak MiB totals and component peaks."""
    if not samples:
        msg = "At least one memory sample is required"
        raise ValueError(msg)
    engine_peak = max(sum(v for k, v in s.items() if k != "api") for s in samples)
    total_peak = max(sum(s.values()) for s in samples)
    api_peak = max(s.get("api", 0) for s in samples)
    keys = {k for s in samples for k in s}
    components = {
        k: round(max(s.get(k, 0) for s in samples) / _MIB, 2) for k in sorted(keys)
    }
    return {
        "samples": len(samples),
        "engine_peak_mib": round(engine_peak / _MIB, 2),
        "total_peak_mib": round(total_peak / _MIB, 2),
        "api_peak_mib": round(api_peak / _MIB, 2),
        "components_peak_mib": components,
    }


@asynccontextmanager
async def monitor_engine(
    engine: str,
    *,
    containers: dict[str, str],
    pids: dict[str, int | None],
) -> AsyncGenerator[list[dict[str, int]]]:
    """Sample memory immediately, every 0.5 s during the window, and on exit."""
    samples: list[dict[str, int]] = []
    stop = asyncio.Event()

    async def capture() -> None:
        samples.append(
            await asyncio.to_thread(
                sample_engine,
                engine,
                containers=containers,
                pids=pids,
            ),
        )

    async def poll() -> None:
        while True:
            try:
                await asyncio.wait_for(stop.wait(), _POLL_SECONDS)
            except TimeoutError:
                await capture()
            else:
                return

    await capture()
    task = asyncio.create_task(poll())
    try:
        yield samples
    finally:
        stop.set()
        await task
        await capture()
