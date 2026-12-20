# SPDX-FileCopyrightText: Queuecumber contributors

"""Run disposable Compose projects on the host without exposing the socket."""

import subprocess
from pathlib import Path
from uuid import uuid4

project = "qc" + uuid4().hex
reports = Path("reports") / project
reports.mkdir(parents=True)
compose = ["docker", "compose", "-p", project]


def command(*args: str, timeout: int = 120, check: bool = True) -> str:
    """Build the Compose command for the test project."""
    with (reports / "commands.log").open("a") as log:
        print(*args, file=log, flush=True)
        result = subprocess.run(
            args,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
        )
        print(result.stdout, file=log)
        if check and result.returncode:
            print(result.stdout[-3000:])
            result.check_returncode()
        return result.stdout.strip()


def dc(*args: str, timeout: int = 120, check: bool = True) -> str:
    """Run the selected Compose command."""
    return command(*compose, *args, timeout=timeout, check=check)


def test(*args: str) -> str:
    """Execute the requested test suite in its container."""
    return dc("exec", "-T", "test", *args)
