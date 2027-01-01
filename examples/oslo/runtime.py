# SPDX-FileCopyrightText: Queuecumber contributors

"""Run an isolated workflow worker and a native subscriptions-only worker."""

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from examples.managed_subscriptions.lab import worker_environment

if TYPE_CHECKING:
    from collections.abc import Generator

    from examples.oslo.brokers import Installation

BIN = Path(sys.executable).with_name("queuecumber")


@contextmanager
def worker(env: dict[str, str], *flags: str) -> Generator[None]:
    """Reap the local worker, including when a check fails."""
    process = subprocess.Popen(  # noqa: S603 - Fixed installed binary and flags.
        [BIN, "worker", "start", *flags],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield
        if process.poll() is not None:
            message = "A local worker exited unexpectedly"
            raise RuntimeError(message)
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


@contextmanager
def workers(
    folder: Path,
    dsn: str,
    installations: tuple[Installation, ...],
) -> Generator[None]:
    """Publish one catalog, then run each worker with only its own role."""
    env = worker_environment()
    env.update(
        PATH=str(BIN.parent) + os.pathsep + env["PATH"],
        QUEUECUMBER_APP="examples.oslo:app",
        QUEUECUMBER_DSN=dsn,
        QUEUECUMBER_LISTEN_DSN=dsn,
        QUEUECUMBER_HTTP="127.0.0.1:0",
        QUEUECUMBER_POOLS='{"workflow":1}',
    )
    catalog = folder / "catalog.json"
    policy = folder / "policy.json"
    policy.write_text(
        json.dumps({"bindings": [site.binding() for site in installations]}),
    )
    catalog.write_bytes(
        subprocess.check_output(  # noqa: S603 - Fixed catalog command.
            [BIN, "catalog", "export"],
            env=env,
            stderr=subprocess.DEVNULL,
            timeout=30,
        ),
    )
    env["QUEUECUMBER_CATALOG_FILE"] = str(catalog)
    subprocess.run(  # noqa: S603 - Fixed migration command.
        [BIN, "db", "migrate"],
        env=env,
        check=True,
        capture_output=True,
        timeout=45,
    )
    reader = {**env, "QUEUECUMBER_SUBSCRIPTION_POLICY": str(policy)}
    del reader["QUEUECUMBER_APP"]
    with (
        worker({**env, "QUEUECUMBER_SUBSCRIPTIONS": "0"}),
        worker(reader, "--subscriptions-only"),
    ):
        yield
