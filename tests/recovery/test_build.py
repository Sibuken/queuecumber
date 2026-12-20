import subprocess
import sys


def test_ac101() -> None:
    assert sys.version_info[:2] == (3, 14)
    assert (
        subprocess.check_output(["queuecumber", "--version"]).strip()
        == b"queuecumber 0.1.0"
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


def test_operator_sql_is_bundled(tmp_path):
    for name, marker in [
        ("roles", "create role qc_worker"),
        ("queue-waits", "BEGIN READ ONLY"),
        ("queue-locks", "pg_catalog.pg_locks"),
    ]:
        sql = subprocess.check_output(
            ["queuecumber", "db", "sql", name], cwd=tmp_path, text=True
        )
        assert marker in sql
    rejected = subprocess.run(
        ["queuecumber", "db", "sql", "../roles.sql"], cwd=tmp_path, capture_output=True
    )
    assert rejected.returncode and not rejected.stdout
