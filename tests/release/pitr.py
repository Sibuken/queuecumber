# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-704. Recover a PostgreSQL 15 cluster to a timestamp between commits."""

import json
from datetime import datetime
from typing import TYPE_CHECKING

from tests.release.lab import POSTGRES_IMAGE, Lab, wait
from tests.release.restore import (
    compare,
    fingerprint_sql,
    offline_query,
    simulate_expiry,
    stage_runs,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class WalLab(Lab):
    """Manage archived WAL for point-in-time recovery."""

    def postgres_mounts(self) -> tuple[str, ...]:
        """Describe the volumes used by the database container."""
        self.archive = self.name + "-archive"
        self.cmd("docker", "volume", "create", self.archive)
        self.callback(self.remove_archive)
        mount = ("-v", self.archive + ":/backup")
        self.cmd(
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            *mount,
            POSTGRES_IMAGE,
            "sh",
            "-ec",
            "mkdir /backup/base /backup/wal && "
            "chown postgres:postgres /backup/base /backup/wal && chmod 700 "
            "/backup/base /backup/wal",
        )
        return mount

    def remove_archive(self) -> None:
        # Docker may still be detaching the volume after stop returns for --rm.
        """Remove the isolated WAL archive."""

        def remove() -> bool:
            result = self.cmd("docker", "volume", "rm", self.archive, check=False)
            if "volume is in use" in result:
                return False
            if result != self.archive:
                raise RuntimeError(result)
            return True

        wait(remove, seconds=10)

    def postgres_settings(self) -> tuple[str, ...]:
        """Return the PostgreSQL configuration for the exercise."""
        return (
            "-c",
            "archive_mode=on",
            "-c",
            (
                "archive_command=test ! -f /backup/wal/%f && "
                "cp %p /backup/wal/%f.partial && "
                "mv /backup/wal/%f.partial /backup/wal/%f"
            ),
        )


def check_boundary(early: set[str], actual: set[str], late: str) -> None:
    """Check the restored state against the requested recovery point."""
    if early != actual or late in actual:
        msg = "PITR boundary mismatch"
        raise ValueError(msg)


def recover(lab: WalLab, target: str) -> Callable:
    """Replay archived WAL to the selected recovery target."""
    node = lab.name + "-pitr"
    lab.cmd(
        "docker",
        "run",
        "-d",
        "--rm",
        "--network",
        "none",
        "--name",
        node,
        "-v",
        lab.archive + ":/backup:ro",
        "--entrypoint",
        "sh",
        POSTGRES_IMAGE,
        "-ec",
        'cp -a /backup/base/. "$PGDATA"/; touch "$PGDATA/recovery.signal"; '
        'chown -R postgres:postgres "$PGDATA"; chmod 700 "$PGDATA"; '
        'exec docker-entrypoint.sh postgres "$@"',
        "sh",
        "-c",
        "max_connections=250",
        "-c",
        "track_commit_timestamp=on",
        "-c",
        "restore_command=cp /backup/wal/%f %p",
        "-c",
        "recovery_target_time=" + target,
        "-c",
        "recovery_target_action=pause",
        "-c",
        "hot_standby=on",
    )
    lab.callback(lab.cmd, "docker", "stop", "-t", "2", node, check=False)
    lab.callback(lab.cmd, "docker", "logs", node, check=False)
    query = offline_query(lab, node)
    wait(
        lambda: (
            "accepting connections"
            in lab.cmd(
                "docker",
                "exec",
                node,
                "pg_isready",
                "-U",
                "postgres",
                check=False,
            )
        ),
    )
    wait(
        lambda: query(
            "select case when pg_is_in_recovery() then "
            "pg_get_wal_replay_pause_state()='paused' else false end::int",
        ),
    )
    return query


def drill(lab: WalLab) -> None:
    """Exercise the recovery procedure end to end."""
    run = ("docker", "exec", "-u", "postgres", lab.name)
    lab.cmd(
        *run,
        "pg_basebackup",
        "-D",
        "/backup/base",
        "--checkpoint=fast",
        "-X",
        "stream",
    )
    lab.cmd(*run, "pg_verifybackup", "/backup/base")
    lab.db.execute("set time zone 'UTC'")
    early = set(stage_runs(lab))
    fingerprint = fingerprint_sql(lab.db)
    expected = lab.one(fingerprint)
    target = lab.one("select clock_timestamp()")
    wait(lambda: lab.one("select clock_timestamp() > %s", target))
    late = lab.start("after")
    commits = dict(
        lab.db.execute("select run_id::text, pg_xact_commit_timestamp(xmin) from runs"),
    )
    assert set(commits) == early | {late}
    assert max(commits[key] for key in early) < target < commits[late]
    segment = lab.one("select pg_walfile_name(pg_current_wal_insert_lsn())")
    lab.one("select pg_switch_wal()")
    wait(
        lambda: lab.one(
            "select (pg_stat_file(%s,true)).size = "
            "pg_size_bytes(current_setting('wal_segment_size'))",
            "/backup/wal/" + segment,
        ),
    )

    query = recover(lab, target.isoformat())
    replay = query(
        "select jsonb_build_object('lsn',pg_last_wal_replay_lsn(),"
        "'last_commit',pg_last_xact_replay_timestamp())",
    )

    assert (
        max(commits[key] for key in early)
        <= datetime.fromisoformat(replay["last_commit"])
        <= target
    )

    def verify() -> None:
        actual = set(query("select jsonb_agg(run_id) from runs"))
        check_boundary(early, actual, late)
        compare(expected, query(fingerprint))

    verify()
    query("do $$ begin perform pg_wal_replay_resume(); end $$; select 1")
    wait(lambda: query("select (not pg_is_in_recovery())::int"))
    verify()
    state = simulate_expiry(query, expected, fingerprint)
    report = {
        "image": POSTGRES_IMAGE,
        "target": target.isoformat(),
        "archived_segment": segment,
        "commits": {key: stamp.isoformat() for key, stamp in commits.items()},
        "replay": replay,
        "retained": sorted(early),
        "excluded": late,
        "tables": expected,
        "simulated_expiry": state,
    }
    (lab.path / "pitr.json").write_text(json.dumps(report, indent=2))
    print("AC-704 PITR passed", target, len(expected), "tables", flush=True)


if __name__ == "__main__":
    with WalLab() as lab:
        drill(lab)
