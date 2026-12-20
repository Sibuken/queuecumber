"""Exercise the quickstart twice on a disposable database."""

import subprocess
from pathlib import Path
from uuid import UUID, uuid4

project = "qc" + uuid4().hex[:16]
compose = ["docker", "compose", "-p", project, "-f", "examples/labels.compose.yaml"]


def run(*args, timeout=120):
    return subprocess.check_output(
        [*compose, *args], text=True, timeout=timeout
    ).strip()


def main():
    report = Path("reports") / project
    report.mkdir(parents=True)
    print(report, flush=True)
    try:
        run("build", "worker", timeout=1200)
        run("up", "-d", "--wait", "worker")

        def submit():
            output = run("run", "--rm", "--no-deps", "client")
            rid, result = output.splitlines()[-2:]
            assert result == "READY / BOX-17"
            return UUID(rid)

        first = submit()
        assert submit() == first
        assert (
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
            == "1"
        )
        print("Quickstart passed", first, flush=True)
    finally:
        try:
            (report / "compose.log").write_text(run("logs"))
        finally:
            run("down", "-v")
            subprocess.run(["docker", "image", "rm", project + "-app"], check=False)


if __name__ == "__main__":
    main()
