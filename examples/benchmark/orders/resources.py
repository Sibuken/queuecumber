# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure cgroup counters for this Compose project, including subprocesses."""

import asyncio
import subprocess
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

SHARED = ("intake", "orders", "carrier")
BACKENDS = {
    "queuecumber": ("worker", "journal"),
    "prefect": ("process", "prefect-server", "prefect-db"),
}


def output(*args: str) -> str:
    """Read output from a bounded subprocess invocation."""
    # Arguments are built by the local launcher, never from order payloads.
    return subprocess.check_output(  # noqa: S603
        args,
        text=True,
        timeout=30,
    ).strip()


@asynccontextmanager
async def monitor(compose: list[str], engine: str) -> AsyncGenerator[list[dict]]:
    """Collect container resource samples while the workload runs."""
    services = SHARED + BACKENDS[engine]
    ids = {s: output(*compose, "ps", "-q", s) for s in services}
    if any(len(cid.splitlines()) != 1 for cid in ids.values()):
        msg = "Expected one container per service"
        raise RuntimeError(msg)
    host = output(
        "docker",
        "context",
        "inspect",
        "--format",
        "{{.Endpoints.docker.Host}}",
    )
    if not host.startswith("unix://"):
        msg = "This benchmark requires a local Docker socket"
        raise ValueError(msg)
    transport = httpx.AsyncHTTPTransport(uds=host.removeprefix("unix://"))
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://docker",
        timeout=10,
    ) as http:

        async def read(cid: str) -> dict:
            resp = await http.get(f"/containers/{cid}/stats?stream=false&one-shot=true")
            stats = resp.raise_for_status().json()
            mem = stats["memory_stats"]
            cache = mem["stats"].get(
                "inactive_file",
                mem["stats"].get("total_inactive_file", 0),
            )
            return {
                "cpu_ns": stats["cpu_stats"]["cpu_usage"]["total_usage"],
                "memory": mem["usage"] - cache,
            }

        samples = []
        stop = asyncio.Event()

        async def sample() -> None:
            values = await asyncio.gather(*(read(cid) for cid in ids.values()))
            samples.append(
                {
                    "time": time.perf_counter(),
                    "stats": dict(zip(ids, values, strict=True)),
                },
            )

        async def poll() -> None:
            while True:
                try:
                    await asyncio.wait_for(stop.wait(), 0.5)
                except TimeoutError:
                    await sample()
                else:
                    return

        await sample()
        task = asyncio.create_task(poll())
        try:
            yield samples
        finally:
            stop.set()
            await task
            await sample()
