"""Optional host adapter for the worker service in an operator-supplied Compose project."""

import argparse
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path

import psycopg

from .backends.postgresql.demand import poll, registered
from .settings import ComposeSettings, WatcherSettings


def validate(minimum: int, watcher: str | None) -> None:
    if minimum < 0 or (minimum == 0 and watcher not in ("compose", "keda")):
        raise ValueError("scale-to-zero requires a watcher")


def watch(
    db: psycopg.Connection,
    project: str,
    service: str,
    build: str,
    *,
    compose_file: Path,
    once: bool = False,
    timeout: float | None = None,
) -> datetime:
    if (
        service != "worker"
        or not re.fullmatch("[a-z0-9][a-z0-9_-]*", project)
        or build != ComposeSettings().build
    ):
        raise ValueError("worker project or build")
    path = compose_file.resolve(strict=True)
    if not path.is_file():
        raise ValueError("Expected a Compose file")
    end = time.monotonic() + timeout if timeout else None
    command = ["docker", "compose", "-p", project, "-f", str(path)]
    while end is None or time.monotonic() < end:
        detected = poll(db, project, build)
        if detected is not None:
            then = time.monotonic()
            if not subprocess.check_output(
                [*command, "ps", "--status", "running", "-q", service], timeout=10
            ).strip():
                subprocess.run(
                    [*command, "up", "--no-recreate", "--no-deps", "-d", service],
                    check=True,
                    timeout=60,
                )
                print("wake_seconds", time.monotonic() - then, flush=True)
                if once:
                    return detected
        time.sleep(1)
    raise TimeoutError("no demand")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("project")
    parser.add_argument("--check-minimum", type=int)
    parser.add_argument(
        "-f",
        "--file",
        type=Path,
        help="Trusted Compose file containing the worker service (or COMPOSE_FILE)",
    )
    args = parser.parse_args()
    settings = WatcherSettings()
    build = settings.build
    if args.check_minimum is not None:
        with psycopg.connect(settings.dsn.get_secret_value(), autocommit=True) as db:
            live = registered(db, args.project, build)
            validate(args.check_minimum, "compose" if live else None)
    else:
        path = args.file or settings.compose_file
        if not path:
            parser.error("Provide --file or set COMPOSE_FILE")
        while True:
            try:
                with psycopg.connect(
                    settings.dsn.get_secret_value(), autocommit=True, connect_timeout=3
                ) as db:
                    watch(db, args.project, "worker", build, compose_file=path)
            except psycopg.OperationalError, subprocess.SubprocessError:
                time.sleep(3)
