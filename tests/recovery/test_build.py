# SPDX-FileCopyrightText: Queuecumber contributors

"""Check the CLI version, import isolation and bundled operator SQL."""

import subprocess
import sys
import tomllib
from pathlib import Path


def test_ac101() -> None:
    assert sys.version_info[:2] == (3, 14)
    version = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text())[
        "project"
    ]["version"]
    assert (
        subprocess.check_output(["queuecumber", "--version"]).strip()
        == f"queuecumber {version}".encode()
    )
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
def guard(event, args):
    if event in ('socket.connect', 'subprocess.Popen', 'os.fork'):
        raise AssertionError(event)
sys.addaudithook(guard)
import queuecumber
""",
        ],
        check=True,
    )


def test_operator_sql_is_bundled(tmp_path: Path) -> None:
    for name, marker in [
        ("roles", "create role qc_worker"),
        ("queue-waits", "BEGIN READ ONLY"),
        ("queue-locks", "pg_catalog.pg_locks"),
    ]:
        sql = subprocess.check_output(
            ["queuecumber", "db", "sql", name],
            cwd=tmp_path,
            text=True,
        )
        assert marker in sql
    rejected = subprocess.run(
        ["queuecumber", "db", "sql", "../roles.sql"],
        check=False,
        cwd=tmp_path,
        capture_output=True,
    )
    assert rejected.returncode
    assert not rejected.stdout
