"""Private Compose network and competing schedulers."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path("tests").resolve()))
from verify import command, dc, project, reports  # noqa: E402


def lab(*args):
    return dc(
        "exec", "-T", "-e", "QUEUECUMBER_APP=scheduler", "test", *args, timeout=240
    )


def outage():
    run = lab("python", "scheduling_tests/outage.py", "begin").splitlines()[-1]
    name = project + "-rate"
    dc(
        "run",
        "-d",
        "--no-deps",
        "--name",
        name,
        "-e",
        "QUEUECUMBER_APP=scheduler",
        "test",
        "queuecumber",
        "worker",
        "start",
    )
    try:
        command(
            "docker",
            "exec",
            name,
            "python",
            "-c",
            "import time,pathlib; p=pathlib.Path('/tmp/at-permit'); end=time.monotonic()+12\nwhile not p.exists() and time.monotonic()<end:time.sleep(.03)\nassert p.exists()",
        )
        dc("stop", "-t", "1", "pool")
        command("docker", "exec", name, "touch", "/tmp/request")
        print(lab("python", "scheduling_tests/outage.py", "offline"))
        dc("start", "pool")
        result = lab("python", "scheduling_tests/outage.py", "end", run)
        (reports / "outage.json").write_text(result + "\n")
        print(result)
    finally:
        (reports / "worker.log").write_text(
            command("docker", "logs", name, check=False)
        )


def main():
    print(reports, flush=True)
    try:
        dc("build", "test", timeout=900)
        dc("up", "-d", "--wait", "--no-build", "db", "pool", "test", "cloud")
        dc("exec", "-T", "db", "postgres", "--version")
        for tool in ("python", "queuecumber", "pyrefly", "protoc"):
            lab(tool, "--version")
        lab("queuecumber", "db", "migrate")
        lab("pyrefly", "check")
        print(
            lab(
                "pytest",
                "-p",
                "no:cacheprovider",
                "-v",
                "-s",
                "--tb=short",
                "scheduling_tests",
                "--junitxml=/tmp/results.xml",
            )
        )
        outage()
    finally:
        dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
        (reports / "compose.log").write_text(dc("logs", check=False))
        dc("down", "-v", "--remove-orphans")
        command("docker", "image", "rm", project + "-runtime", check=False)


if __name__ == "__main__":
    main()
