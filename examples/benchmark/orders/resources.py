# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure cgroup counters for this Compose project, including subprocesses."""

import asyncio
import subprocess
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import httpx
from psycopg.rows import dict_row

from examples.benchmark.orders.stats import BACKENDS, SHARED

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    import psycopg


def postgres_sample(db: psycopg.Connection) -> dict:
    """Read cumulative counters and sampled concurrency without resetting stats."""
    with db.cursor(row_factory=dict_row) as cursor:
        row = cursor.execute(
            """
            select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint as wal,
                   xact_commit, xact_rollback, blks_hit, blks_read, temp_bytes,
                   deadlocks, extract(epoch from stats_reset)::float8 as reset,
                   sessions, activity.*
            from pg_stat_database cross join lateral (
                select count(*) as connections,
                       count(*) filter (where state='active') as active,
                       count(*) filter (where wait_event_type='Lock') as waiting
                from pg_stat_activity
                where datname=current_database() and backend_type='client backend'
                  and pid<>pg_backend_pid()
            ) activity where datname=current_database()
            """,
        ).fetchone()
        if row is None:
            msg = "Missing PostgreSQL statistics"
            raise RuntimeError(msg)
        return row


def output(*args: str) -> str:
    """Read output from a bounded subprocess invocation."""
    # Arguments are built by the local launcher, never from order payloads.
    return subprocess.check_output(  # noqa: S603
        args,
        text=True,
        timeout=30,
    ).strip()


def _containers(
    compose: list[str],
    engine: str,
    workers: int | None,
) -> tuple[dict[str, list[str]], list[str]]:
    services = SHARED + BACKENDS[engine]
    ids = {s: output(*compose, "ps", "-q", s).splitlines() for s in services}
    if any(
        len(group) != ((workers or 1) if s == "worker" else 1)
        for s, group in ids.items()
    ):
        msg = "Unexpected number of containers"
        raise RuntimeError(msg)
    urls = []
    for index in range(1, (workers or 0) + 1):
        addr = output(*compose, "port", "--index", str(index), "worker", "8080")
        urls.append(f"http://{addr}/metrics")
    return ids, urls


@asynccontextmanager
async def monitor(
    compose: list[str],
    engine: str,
    databases: dict[str, psycopg.Connection],
    workers: int | None,
) -> AsyncGenerator[list[dict]]:
    """Collect container resource samples while the workload runs."""
    ids, urls = _containers(compose, engine, workers)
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
    async with (
        httpx.AsyncClient(trust_env=False) as probes,
        httpx.AsyncClient(
            transport=transport,
            base_url="http://docker",
            timeout=10,
        ) as http,
    ):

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

        async def group_stats(group: list[str]) -> dict:
            stats = await asyncio.gather(*(read(cid) for cid in group))
            return {k: sum(item[k] for item in stats) for k in ("cpu_ns", "memory")}

        async def scrape(url: str, *, complete: bool) -> list[str]:
            body = (await probes.get(url)).raise_for_status().text
            return [
                line
                for line in body.splitlines()
                if line.startswith("queuecumber_postgres_")
                and (complete or "_seconds_" not in line)
            ]

        samples = []
        stop = asyncio.Event()

        async def sample(*, complete: bool = False) -> None:
            values = await asyncio.gather(
                *(group_stats(group) for group in ids.values()),
                *(asyncio.to_thread(postgres_sample, db) for db in databases.values()),
                *(scrape(url, complete=complete) for url in urls),
            )
            samples.append(
                {
                    "time": time.perf_counter(),
                    "stats": dict(zip(ids, values[: len(ids)], strict=True)),
                    "postgres": dict(
                        zip(
                            databases,
                            values[len(ids) : len(ids) + len(databases)],
                            strict=True,
                        ),
                    ),
                    "workers": values[len(ids) + len(databases) :],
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

        await sample(complete=True)
        task = asyncio.create_task(poll())
        try:
            yield samples
        finally:
            stop.set()
            await task
            await sample(complete=True)
