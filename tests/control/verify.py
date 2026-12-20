# SPDX-FileCopyrightText: Queuecumber contributors

"""Private databases for two execution clusters and an independent identity store."""

from tests.support.compose import command, compose, dc, project, reports, test

compose.extend(["-f", "compose.yaml", "-f", "tests/control/stack.yaml"])
print(reports, flush=True)
try:
    dc("build", "test", timeout=900)
    dc(
        "up",
        "-d",
        "--wait",
        "--no-build",
        "db",
        "west",
        "identity",
        "pool",
        "test",
        "cloud",
    )
    dc("exec", "-T", "db", "postgres", "--version")
    for tool in ("python", "queuecumber", "pyrefly", "protoc"):
        test(tool, "--version")
    test("pyrefly", "check")
    print(
        test(
            "pytest",
            "-p",
            "no:cacheprovider",
            "-v",
            "-s",
            "--tb=short",
            "tests/control",
            "--junitxml=/tmp/results.xml",
        ),
    )
finally:
    dc("cp", "test:/tmp/results.xml", str(reports / "results.xml"), check=False)
    (reports / "compose.log").write_text(dc("logs", check=False))
    dc("down", "-v", "--remove-orphans")
    command("docker", "image", "rm", project + "-runtime", check=False)
