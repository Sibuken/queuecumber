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
_PROC = Path("/proc")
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


def _read_rss_bytes(pid: int, *, root: bool) -> int | None:
    rss_kb = None
    swap_kb = None
    try:
        for line in (_PROC / str(pid) / "status").read_text().splitlines():
            if line.startswith("State:") and line.split()[1] == "Z":
                return None if root else 0
            if line.startswith("VmRSS:"):
                rss_kb = int(line.split()[1])
            elif line.startswith("VmSwap:"):
                swap_kb = int(line.split()[1])
    except FileNotFoundError, ProcessLookupError:
        # A reaped child no longer contributes memory. Its children may
        # still be alive, so keep walking the original process tree.
        return None if root else 0
    except OSError, IndexError, ValueError:
        return None
    if rss_kb is None or swap_kb is None:
        return None
    return (rss_kb + swap_kb) * 1024


def _proc_children() -> dict[int, list[int]]:
    children: dict[int, list[int]] = {}
    for entry in _PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            ppid = int(stat.rpartition(")")[2].split()[1])
        except OSError, IndexError, ValueError:
            continue
        children.setdefault(ppid, []).append(int(entry.name))
    return children


def process_tree_rss_bytes(root_pid: int) -> int | None:
    """Sum process-tree RSS plus swap on Linux, or RSS via ps without procfs."""
    snapshot: dict[int, int] | None = None
    try:
        children = _proc_children()
    except OSError:
        children = {}
        snapshot = {}
        try:
            output = subprocess.check_output(
                ["/bin/ps", "-axo", "pid=,ppid=,rss="],
                text=True,
                timeout=5,
            )
            for line in output.splitlines():
                pid, ppid, rss = map(int, line.split())
                children.setdefault(ppid, []).append(pid)
                snapshot[pid] = rss * 1024
        except OSError, subprocess.SubprocessError, ValueError:
            return None
    total = 0
    visited: set[int] = set()
    queue = deque([root_pid])
    while queue:
        pid = queue.popleft()
        if pid in visited:
            continue
        visited.add(pid)
        value = (
            snapshot.get(pid)
            if snapshot is not None
            else _read_rss_bytes(pid, root=pid == root_pid)
        )
        if value is None:
            return None
        total += value
        queue.extend(children.get(pid, ()))
    return total


def _container_swap_bytes(docker_bin: str, cid: str) -> int | None:
    if cid not in _SWAP_PATHS and _PROC.is_dir():
        swap_path: Path | None = None
        try:
            # Container IDs are resolved locally by the launcher from compose ps.
            pid_text = subprocess.check_output(  # noqa: S603
                [docker_bin, "inspect", "--format", "{{.State.Pid}}", cid],
                text=True,
                timeout=5,
            ).strip()
            pid = int(pid_text)
            for line in (_PROC / str(pid) / "cgroup").read_text().splitlines():
                if line.startswith("0::"):
                    rel = line.removeprefix("0::").strip().lstrip("/")
                    candidate = Path("/sys/fs/cgroup") / rel / "memory.swap.current"
                    if candidate.exists():
                        swap_path = candidate
                    break
        except OSError, subprocess.SubprocessError, ValueError:
            swap_path = None
        _SWAP_PATHS[cid] = swap_path
    path = _SWAP_PATHS.get(cid)
    try:
        if path is not None:
            return int(path.read_text())
        # On macOS the container cgroup lives inside Docker's Linux VM.
        raw = subprocess.check_output(  # noqa: S603
            [docker_bin, "exec", cid, "cat", "/sys/fs/cgroup/memory.swap.current"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        return int(raw)
    except OSError, subprocess.SubprocessError, ValueError:
        return None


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
                swap = _container_swap_bytes(docker_bin, full_id)
                if swap is not None:
                    result[name] = used + swap
                break
    return result


_TARGETS = {
    "prefect_warm": (("prefect_db",), ("prefect_server",)),
    "prefect": (("prefect_db",), ("prefect_server", "prefect_worker")),
    "queuecumber": (("worker", "journal"), ()),
    "temporal": (("temporal", "temporal_db"), ("temporal_worker",)),
}


def sample_engine(
    engine: str,
    *,
    containers: dict[str, str],
    pids: dict[str, int | None],
) -> dict[str, int | None]:
    """Capture one memory snapshot (bytes) for an engine and the shared API."""
    services, processes = _TARGETS[engine]
    targets = {name: cid for name in services if (cid := containers.get(name))}
    try:
        usage = container_mem_bytes(targets)
    except OSError, subprocess.SubprocessError, ValueError:
        usage = {}
    sample = {name: usage.get(name) for name in services}
    for name in (*processes, "api"):
        pid = pids.get(name)
        sample[name] = process_tree_rss_bytes(pid) if pid is not None else None
    return sample


def summarize_memory(samples: list[dict[str, int | None]]) -> dict[str, object]:
    """Convert raw byte snapshots into peak MiB totals and component peaks."""

    def peak(keys: set[str]) -> float | None:
        totals = []
        for sample in samples:
            values = [v for key in keys if (v := sample.get(key)) is not None]
            if values and len(values) == len(keys):
                totals.append(sum(values))
        return round(max(totals) / _MIB, 2) if totals else None

    keys = {key for sample in samples for key in sample}
    return {
        "samples": len(samples),
        "engine_peak_mib": peak(keys - {"api"}),
        "total_peak_mib": peak(keys | {"api"}),
        "api_peak_mib": peak({"api"}),
        "components_peak_mib": {key: peak({key}) for key in sorted(keys)},
    }


@asynccontextmanager
async def monitor_engine(
    engine: str,
    *,
    containers: dict[str, str],
    pids: dict[str, int | None],
) -> AsyncGenerator[list[dict[str, int | None]]]:
    """Sample memory immediately, every 0.5 s during the window, and on exit."""
    samples: list[dict[str, int | None]] = []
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
