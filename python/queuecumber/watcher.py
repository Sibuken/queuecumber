"""Host watcher. The sole permitted target is the packaged worker service."""

import argparse
import os
import re
import subprocess
import time
from datetime import datetime

import psycopg


def validate(minimum: int, watcher: str | None) -> None:
    if minimum < 0 or (minimum == 0 and watcher not in ("compose", "keda")):
        raise ValueError("scale-to-zero requires a watcher")


def watch(
    db: psycopg.Connection,
    project: str,
    service: str,
    build: str,
    *,
    once: bool = False,
    timeout: float | None = None,
) -> datetime:
    if (
        service != "worker"
        or not re.fullmatch("[a-z0-9][a-z0-9_-]*", project)
        or build != os.environ["QC_BUILD"]
    ):
        raise ValueError("worker project or build")
    if not db.autocommit:
        raise ValueError("watcher requires autocommit")
    end = time.monotonic() + timeout if timeout else None
    command = ["docker", "compose", "-p", project, "-f", "deploy/compose.yaml"]
    while end is None or time.monotonic() < end:
        db.execute(
            """insert into queuecumber.watchers values(%s,%s,now()+interval '10 seconds')
        on conflict(project,build) do update set expires_at=excluded.expires_at""",
            (project, build),
        )
        row = db.execute(
            """select queuecumber.wake_demand('default',null),clock_timestamp() from queuecumber.deployments
         where namespace='cloud' and worker_group='cloud' and build=%s""",
            (build,),
        ).fetchone()
        if row and row[0]:
            then = time.monotonic()
            if not subprocess.check_output(
                [*command, "ps", "--status", "running", "-q", service], timeout=10
            ).strip():
                subprocess.run(
                    [*command, "up", "--no-recreate", "-d", service],
                    check=True,
                    timeout=60,
                )
                print("wake_seconds", time.monotonic() - then, flush=True)
                if once:
                    return row[1]
        time.sleep(1)
    raise TimeoutError("no demand")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("project")
    parser.add_argument("--check-minimum", type=int)
    args = parser.parse_args()
    build = os.environ["QC_BUILD"]
    if args.check_minimum is not None:
        with psycopg.connect(os.environ["WATCH_DSN"], autocommit=True) as db:
            row = db.execute(
                "select 1 from queuecumber.watchers where project=%s and build=%s and expires_at>now()",
                (args.project, build),
            ).fetchone()
            validate(args.check_minimum, "compose" if row else None)
    else:
        while True:
            try:
                with psycopg.connect(
                    os.environ["WATCH_DSN"], autocommit=True, connect_timeout=3
                ) as db:
                    watch(db, args.project, "worker", build)
            except psycopg.OperationalError, subprocess.SubprocessError:
                time.sleep(3)
