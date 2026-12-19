"""Install schema and publish the local catalog in one transaction."""

import os
from pathlib import Path
from typing import cast, LiteralString
import psycopg
from psycopg.types.json import Jsonb


def migrate() -> None:
    from examples.snapshot import app

    with (
        psycopg.connect(
            os.environ["QUEUECUMBER_LISTEN_DSN"], connect_timeout=5
        ) as conn,
        conn.transaction(),
    ):
        conn.execute("select pg_advisory_xact_lock(17439001)")
        conn.execute(cast(LiteralString, Path("migrations/001.sql").read_text()))
        for h in app.handlers.values():
            conn.execute(
                "insert into catalog values(%s,%s,%s) on conflict do nothing",
                (h.name, Jsonb(h.definition), h.registration),
            )
            if conn.execute(
                "select definition from catalog where name=%s", (h.name,)
            ).fetchone() != (h.definition,):
                raise ValueError("registration conflict")


if __name__ == "__main__":
    migrate()
