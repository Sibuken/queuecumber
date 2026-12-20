# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise the quickstart twice on a disposable database."""

import subprocess
from pathlib import Path
from uuid import UUID, uuid4

project = "qc" + uuid4().hex[:16]
compose = ["docker", "compose", "-p", project, "-f", "examples/labels.compose.yaml"]


def run(*args: str, timeout: float = 120) -> str:
    """Run a bounded command in the tutorial Compose project."""
    return subprocess.check_output(
        [*compose, *args],
        text=True,
        timeout=timeout,
    ).strip()


def main() -> None:
    """Run the introductory workflow twice and verify idempotency."""
    report = Path("reports") / project
    report.mkdir(parents=True)
    print(report, flush=True)
    try:
        run("build", "worker", timeout=1200)
        run("up", "-d", "--wait", "worker")

        def submit() -> UUID:
            output = run("run", "--rm", "--no-deps", "client")
            rid, result = output.splitlines()[-2:]
            if result != "READY / BOX-17":
                msg = "Unexpected tutorial workflow output"
                raise RuntimeError(msg)
            return UUID(rid)

        first = submit()
        if submit() != first:
            msg = "Duplicate submission started another run"
            raise RuntimeError(msg)
        if (
            run(
                "exec",
                "-T",
                "db",
                "psql",
                "-U",
                "qc",
                "-Atc",
                "select count(*) from queuecumber.runs",
            )
            != "1"
        ):
            msg = "Expected one persisted workflow run"
            raise RuntimeError(msg)
        print("Quickstart passed", first, flush=True)
    finally:
        try:
            (report / "compose.log").write_text(run("logs"))
        finally:
            run("down", "-v")
            subprocess.run(["docker", "image", "rm", project + "-app"], check=False)


if __name__ == "__main__":
    main()
