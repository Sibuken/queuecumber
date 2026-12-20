# SPDX-FileCopyrightText: Queuecumber contributors

"""Wake a worker in an operator-supplied Compose project."""

import argparse
import re
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING

import psycopg

from .backends.postgresql.demand import poll, registered
from .settings import ComposeSettings, WatcherSettings

if TYPE_CHECKING:
    from datetime import datetime


def validate(minimum: int, watcher: str | None) -> None:
    """Require a watcher when no worker stays online."""
    if minimum < 0 or (minimum == 0 and watcher not in ("compose", "keda")):
        msg = "scale-to-zero requires a watcher"
        raise ValueError(msg)


def watch(  # noqa: PLR0913 - Keep the documented keyword options explicit.
    db: psycopg.Connection,
    project: str,
    service: str,
    build: str,
    *,
    compose_file: Path,
    once: bool = False,
    timeout: float | None = None,
) -> datetime:
    """Start a Compose worker when the journal reports demand."""
    if (
        service != "worker"
        or not re.fullmatch("[a-z0-9][a-z0-9_-]*", project)
        or build != ComposeSettings().build
    ):
        msg = "worker project or build"
        raise ValueError(msg)
    path = compose_file.resolve(strict=True)
    if not path.is_file():
        msg = "Expected a Compose file"
        raise ValueError(msg)
    end = time.monotonic() + timeout if timeout else None
    command = ["docker", "compose", "-p", project, "-f", str(path)]
    while end is None or time.monotonic() < end:
        detected = poll(db, project, build)
        if detected is not None:
            then = time.monotonic()
            # Validated Compose project and service, no shell.
            if not subprocess.check_output(  # noqa: S603
                [*command, "ps", "--status", "running", "-q", service],
                timeout=10,
            ).strip():
                # Validated Compose project and service, no shell.
                subprocess.run(  # noqa: S603
                    [*command, "up", "--no-recreate", "--no-deps", "-d", service],
                    check=True,
                    timeout=60,
                )
                print("wake_seconds", time.monotonic() - then, flush=True)
                if once:
                    return detected
        time.sleep(1)
    msg = "no demand"
    raise TimeoutError(msg)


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
                    settings.dsn.get_secret_value(),
                    autocommit=True,
                    connect_timeout=3,
                ) as db:
                    watch(db, args.project, "worker", build, compose_file=path)
            except psycopg.OperationalError, subprocess.SubprocessError:
                time.sleep(3)
