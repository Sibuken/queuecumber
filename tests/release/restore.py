# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-704. Verify one logical backup in a disposable, offline PostgreSQL 15."""

import json
import subprocess
from typing import TYPE_CHECKING

import psycopg
from psycopg import sql

from tests.release.lab import Lab, wait
from tests.support.postgres import claim, finish, session

if TYPE_CHECKING:
    from collections.abc import Callable


def fingerprint_sql(db: psycopg.Connection) -> str:
    """Compare every table, including empty ones, without exporting payloads."""
    tables = db.execute(
        "select tablename from pg_catalog.pg_tables where "
        "schemaname='queuecumber' order by tablename",
    ).fetchall()
    if not tables:
        msg = "No Queuecumber tables"
        raise ValueError(msg)
    # Hash each row before sorting to bound the sort keys for large JSON payloads.
    part = sql.SQL("""
        select {} as name, jsonb_build_array(count(*),
        encode(sha256(convert_to(coalesce(string_agg(digest, '' order by
            digest collate "C"), ''), 'UTF8')), 'hex')
        ) as fingerprint
        from (
        select encode(sha256(convert_to(to_jsonb(t)::text, 'UTF8')), 'hex')
            as digest
        from {} t
        ) as hashes
        """)
    parts = sql.SQL(" union all ").join(
        part.format(sql.Literal(name), sql.Identifier("queuecumber", name))
        for (name,) in tables
    )
    return (
        sql.SQL("select jsonb_object_agg(name, fingerprint) from ({}) as counts")
        .format(parts)
        .as_string(db)
    )


def compare(expected: dict, restored: dict) -> None:
    """Check the restored database against the backup."""
    changed = sorted(
        name
        for name in expected.keys() | restored.keys()
        if expected.get(name) != restored.get(name)
    )
    if changed:
        raise ValueError("Restore mismatch in " + ", ".join(changed))


def backup(
    lab: Lab,
    during_copy: Callable[[], None] | None = None,
) -> tuple[dict, bytes, str]:
    """Capture a consistent database backup."""
    with lab.db.transaction():
        lab.db.execute("set transaction isolation level repeatable read, read only")
        lab.db.execute("set local time zone 'UTC'")
        snapshot, stamp, lsn = lab.db.execute(
            "select pg_export_snapshot(), transaction_timestamp(), "
            "pg_current_wal_lsn()",
        ).fetchone()
        fingerprint = fingerprint_sql(lab.db)
        expected = lab.one(fingerprint)
        rows = lab.db.execute(
            "select run_id::text,status,revision from runs order by run_id",
        ).fetchall()
        (lab.path / "backup.json").write_text(json.dumps(rows))
        if during_copy:
            during_copy()
        dump = subprocess.check_output(
            [
                "docker",
                "exec",
                lab.name,
                "pg_dump",
                "-U",
                "postgres",
                "-Fc",
                "--snapshot",
                snapshot,
                "postgres",
            ],
            timeout=60,
        )
    metadata = {
        "snapshot": snapshot,
        "at": stamp.isoformat(),
        "wal_observed": str(lsn),
        "tables": expected,
    }
    (lab.path / "backup-manifest.json").write_text(json.dumps(metadata, indent=2))
    return expected, dump, fingerprint


def offline_query(lab: Lab, node: str) -> Callable:
    """Query the restored database before starting workers."""
    run = ["docker", "exec", "-i", node]

    def query(statement: str) -> object:
        result = lab.cmd(
            *run,
            "psql",
            "-X",
            "-qAt",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
            data="set time zone 'UTC'; set search_path=queuecumber,pg_catalog;\n"
            + statement
            + "\n",
        )
        return json.loads(result)

    return query


def restore(
    lab: Lab,
    during_copy: Callable[[], None] | None = None,
) -> tuple[Callable, dict, str]:
    """Restore the journal from the selected backup."""
    expected, dump, fingerprint = backup(lab, during_copy)
    node = lab.name + "-restore"
    image = lab.cmd("docker", "inspect", "-f", "{{.Image}}", lab.name)
    lab.cmd(
        "docker",
        "run",
        "-d",
        "--rm",
        "--network",
        "none",
        "--name",
        node,
        "-e",
        "POSTGRES_PASSWORD",
        image,
    )
    lab.callback(lab.cmd, "docker", "stop", "-t", "2", node)
    run = ["docker", "exec", "-i", node]
    wait(
        lambda: (
            "accepting connections"
            in lab.cmd(*run, "pg_isready", "-h", "127.0.0.1", check=False)
        ),
    )
    subprocess.run(
        [
            *run,
            "pg_restore",
            "-U",
            "postgres",
            "--no-owner",
            "--no-acl",
            "--single-transaction",
            "--exit-on-error",
            "-d",
            "postgres",
        ],
        input=dump,
        check=True,
        timeout=60,
    )

    query = offline_query(lab, node)
    restored = query(fingerprint)
    (lab.path / "restore-manifest.json").write_text(json.dumps(restored, indent=2))
    compare(expected, restored)
    print("restore", expected["runs"][0], "runs,", len(expected), "tables", flush=True)
    return query, expected, fingerprint


def simulate_expiry(query: Callable, expected: dict, fingerprint: str) -> dict:
    """Advance lease deadlines to exercise recovery."""
    state = query("""begin;
        update attempts set lease_until=clock_timestamp() where state='RUNNING';
        do $$ begin perform tick(); perform tick(); end $$;
        select jsonb_build_object('status',r.status,'attempts',
            (select count(*) from attempts where run_id=r.run_id and step_id='s1'),
            'ready',(select count(*) from commands
                       where run_id=r.run_id and state='READY'),
            'review',(select count(*) from history
                       where run_id=r.run_id and data->>'event'='NeedsReview'))
        from runs r where workflow='cloud.work.v1';
        rollback;""")
    assert state == {
        "status": "NEEDS_REVIEW",
        "attempts": 1,
        "ready": 0,
        "review": 1,
    }, state
    compare(expected, query(fingerprint))
    return state


def stage_runs(lab: Lab) -> tuple[str, str, str]:
    """Create running and closed requests for the restore test."""
    db = lab.db
    sid = session(db)
    # Model a dispatched non-idempotent step whose result has not been recorded.
    uncertain = lab.start("hold", workflow="cloud.work.v1")
    finish(
        db,
        claim(db, sid),
        command={"step_id": "s1", "handler": "cloud.short.v1", "input": "hold"},
    )
    job = claim(db, sid, "async_io")
    assert job["token"]["run_id"] == uncertain
    timer = lab.start("watch", workflow="cloud.observe.v1")
    finish(
        db,
        claim(db, sid),
        command={"kind": "sleep", "duration_ms": 600000, "step_id": "s1"},
    )
    queued = lab.start("pending")
    return uncertain, timer, queued


def drill(lab: Lab) -> None:
    """Exercise the recovery procedure end to end."""
    db = lab.db
    uncertain, timer, queued = stage_runs(lab)
    late = []

    def after_snapshot() -> None:
        with lab.connection() as writer:
            late.append(lab.start("after", conn=writer))

    query, expected, fingerprint = restore(lab, after_snapshot)
    restored = set(query("select jsonb_agg(run_id) from runs"))
    assert restored == {uncertain, timer, queued}
    current = {row[0] for row in db.execute("select run_id::text from runs")}
    assert current - restored == set(late)
    # These mutations are rolled back and never touch the original database.
    detected = []
    for table, change in (
        ("history", "update history set data=data || '{\"probe\":true}'::jsonb"),
        ("timers", "delete from timers"),
        ("commands", "delete from commands where state='READY'"),
        ("request_keys", "delete from request_keys"),
    ):
        changed = query(f"begin; {change}; {fingerprint}; rollback;")
        assert expected["runs"] == changed["runs"]
        try:
            compare(expected, changed)
        except ValueError as exc:
            failure = str(exc)
        else:
            raise AssertionError(table)
        assert failure == "Restore mismatch in " + table
        detected.append(table)
    compare(expected, query(fingerprint))
    state = simulate_expiry(query, expected, fingerprint)
    (lab.path / "reconciliation.json").write_text(
        json.dumps(
            {
                "detected_changes": detected,
                "after_snapshot": late,
                "uncertain": uncertain,
                "simulated_expiry": state,
            },
            indent=2,
        ),
    )
    print("AC-704 isolated restore passed", flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        drill(lab)
