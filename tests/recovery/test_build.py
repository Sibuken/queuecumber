# SPDX-FileCopyrightText: Queuecumber contributors

"""Check the CLI version, import isolation and bundled operator SQL."""

import platform
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from packaging.specifiers import SpecifierSet


def test_ac101() -> None:
    project = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text())[
        "project"
    ]
    assert platform.python_version() in SpecifierSet(project["requires-python"])
    version = project["version"]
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
    binary = shutil.which("queuecumber")
    assert binary
    for name, marker in [
        ("roles", "create role qc_worker"),
        ("queue-waits", "BEGIN READ ONLY"),
        ("queue-locks", "pg_catalog.pg_locks"),
    ]:
        sql = subprocess.check_output(
            [binary, "db", "sql", name],
            env={"PATH": str(tmp_path)},
            cwd=tmp_path,
            text=True,
        )
        assert marker in sql
        folder = "admin" if name == "roles" else "diagnostics"
        asset = Path(__file__).parents[2] / "crates/queuecumber-postgres/sql" / folder
        assert sql == (asset / (name.replace("-", "_") + ".sql")).read_text()
    rejected = subprocess.run(
        ["queuecumber", "db", "sql", "../roles.sql"],
        check=False,
        cwd=tmp_path,
        capture_output=True,
    )
    assert rejected.returncode
    assert not rejected.stdout


@pytest.mark.parametrize(
    ("command", "settings", "expected"),
    [
        (
            "worker start",
            {"QUEUECUMBER_BACKEND": "redis"},
            "unsupported QUEUECUMBER_BACKEND",
        ),
        (
            "db migrate",
            {"QUEUECUMBER_BACKEND": "unknown"},
            "unsupported QUEUECUMBER_BACKEND",
        ),
        ("worker start", {"QUEUECUMBER_DB_POOL_SIZE": "2"}, "QUEUECUMBER_DB_POOL_SIZE"),
        (
            "outbox relay",
            {"QUEUECUMBER_RELAY_CONCURRENCY": "33"},
            "QUEUECUMBER_RELAY_CONCURRENCY",
        ),
        (
            "outbox status",
            {"QUEUECUMBER_OUTBOX_BACKEND": "unknown"},
            "unsupported QUEUECUMBER_OUTBOX_BACKEND",
        ),
        (
            "outbox status",
            {"QUEUECUMBER_BACKEND": "unknown"},
            "QUEUECUMBER_OUTBOX_DSN",
        ),
        ("outbox status", {}, "QUEUECUMBER_OUTBOX_DSN"),
        ("outbox relay", {}, "QUEUECUMBER_OUTBOX_DSN"),
        (
            "ui",
            {
                "QUEUECUMBER_UI_PORT": "0",
                "QUEUECUMBER_CLUSTERS": '{"east":"do-not-print"}',
            },
            "invalid QUEUECUMBER_CLUSTERS",
        ),
        (
            "ui",
            {
                "QUEUECUMBER_UI_PORT": "0",
                "QUEUECUMBER_CLUSTERS": (
                    '{"east":{"dsn_env":"do-not-print","permissions":[]}}'
                ),
            },
            "cluster DSN",
        ),
        (
            "ui",
            {
                "QUEUECUMBER_UI_PORT": "0",
                "QUEUECUMBER_CLUSTERS": "{}",
                "QUEUECUMBER_WEBHOOKS": '{"east":"do-not-print"}',
            },
            "invalid webhook configuration",
        ),
        *[
            (
                "ui",
                {
                    "QUEUECUMBER_UI_PORT": "0",
                    "QUEUECUMBER_CLUSTERS": (
                        '{"east":{"dsn_env":"QUEUECUMBER_DSN","permissions":[]}}'
                    ),
                    **values,
                },
                error,
            )
            for values, error in [
                ({}, "Set QUEUECUMBER_API_KEYS"),
                ({"QUEUECUMBER_API_KEYS": "[]"}, "invalid QUEUECUMBER_API_KEYS"),
                (
                    {"QUEUECUMBER_API_KEYS": "do-not-print"},
                    "invalid QUEUECUMBER_API_KEYS",
                ),
                (
                    {"QUEUECUMBER_SESSION_SECRET": "do-not-print"},
                    "invalid QUEUECUMBER_SESSION_SECRET",
                ),
            ]
        ],
        ("watch -invalid --check-minimum 0", {}, "usage: queuecumber watch"),
    ],
)
def test_native_configuration(
    command: str,
    settings: dict[str, str],
    expected: str,
    tmp_path: Path,
) -> None:
    """Reject invalid configuration before starting a child or contacting storage."""
    binary = shutil.which("queuecumber")
    assert binary
    result = subprocess.run(
        [binary, *command.split()],
        env={
            "PATH": str(tmp_path),
            "QUEUECUMBER_DSN": "do-not-print",
            "QUEUECUMBER_LISTEN_DSN": "do-not-print",
            **settings,
        },
        check=False,
        text=True,
        capture_output=True,
        timeout=3,
    )
    assert result.returncode
    assert expected in result.stderr
    assert "do-not-print" not in result.stderr
