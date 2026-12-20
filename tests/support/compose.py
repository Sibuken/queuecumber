"""Shared host-side runner for disposable test projects. Never expose the Docker socket to a worker."""

import subprocess
from pathlib import Path
from uuid import uuid4

project = "qc" + uuid4().hex
reports = Path("reports") / project
reports.mkdir(parents=True)
compose = ["docker", "compose", "-p", project]


def command(*args: str, timeout: int = 120, check: bool = True) -> str:
    with (reports / "commands.log").open("a") as log:
        print(*args, file=log, flush=True)
        result = subprocess.run(
            args,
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


def dc(*args: str, **kwargs) -> str:
    return command(*compose, *args, **kwargs)


def test(*args: str) -> str:
    return dc("exec", "-T", "test", *args)
