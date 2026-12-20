# SPDX-FileCopyrightText: Queuecumber contributors

"""PostgreSQL demand and liveness checks for a host-side observer."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime

    import psycopg


def poll(db: psycopg.Connection, project: str, build: str) -> datetime | None:
    """Refresh the observer lease and return the database time if work is due."""
    if not db.autocommit:
        msg = "watcher requires autocommit"
        raise ValueError(msg)
    db.execute(
        """insert into queuecumber.watchers values(%s,%s,now()+interval '10 seconds')
           on conflict(project,build) do update set expires_at=excluded.expires_at""",
        (project, build),
    )
    row = db.execute(
        """select queuecumber.wake_demand('default',null),clock_timestamp()
           from queuecumber.deployments
           where namespace='cloud' and worker_group='cloud' and build=%s""",
        (build,),
    ).fetchone()
    return row[1] if row and row[0] else None


def registered(db: psycopg.Connection, project: str, build: str) -> bool:
    """Check for an unexpired observer lease."""
    return (
        db.execute(
            """select 1 from queuecumber.watchers
           where project=%s and build=%s and expires_at>now()""",
            (project, build),
        ).fetchone()
        is not None
    )
