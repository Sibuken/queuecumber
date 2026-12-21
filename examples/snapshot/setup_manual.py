# SPDX-FileCopyrightText: Queuecumber contributors

"""Install the snapshot application's optional manual-start record."""

import psycopg

from queuecumber.settings import cluster_dsn


def setup_manual(conn: psycopg.Connection) -> None:
    """Create the example table alongside an existing journal."""
    conn.execute("create schema if not exists snapshot_example")
    conn.execute("""
        create table if not exists snapshot_example.manual_operations (
            run_id uuid primary key references queuecumber.runs(run_id),
            volume_id text not null,
            actor text not null
        )
    """)


if __name__ == "__main__":
    dsn = cluster_dsn("QUEUECUMBER_LISTEN_DSN")
    with psycopg.connect(dsn.get_secret_value()) as db:
        setup_manual(db)
