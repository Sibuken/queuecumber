"""Install schema and publish the local catalog in one transaction."""

import os
from pathlib import Path
from typing import cast, LiteralString
import psycopg
from psycopg.types.json import Jsonb


def migrate() -> None:
    from .registry import app

    with (
        psycopg.connect(
            os.environ["QUEUECUMBER_LISTEN_DSN"], connect_timeout=5
        ) as conn,
        conn.transaction(),
    ):
        conn.execute("select pg_advisory_xact_lock(17439001)")
        conn.execute(cast(LiteralString, Path("migrations/001.sql").read_text()))
        conn.execute(cast(LiteralString, Path("migrations/002.sql").read_text()))
        conn.execute(cast(LiteralString, Path("migrations/003.sql").read_text()))
        conn.execute(cast(LiteralString, Path("migrations/004.sql").read_text()))
        for h in app.handlers.values():
            conn.execute(
                "insert into catalog values(%s,%s,%s) on conflict do nothing",
                (h.name, Jsonb(h.definition), h.registration),
            )
            if conn.execute(
                "select definition from catalog where name=%s", (h.name,)
            ).fetchone() != (h.definition,):
                raise ValueError("registration conflict")

        for name, policy in app.rates.items():
            conn.execute(
                "insert into rate_policies values(%s,%s,%s) on conflict do nothing",
                (name, policy["rate"], policy["burst"]),
            )
            if not conn.execute(
                "select 1 from rate_policies where policy=%s and rate=%s and burst=%s",
                (name, policy["rate"], policy["burst"]),
            ).fetchone():
                raise ValueError("rate conflict")
        for definition in app.schedules.values():
            conn.execute(
                "select publish_schedule(%s,%s)",
                (Jsonb(definition), os.getenv("QUEUECUMBER_BUILD", "001")),
            )


if __name__ == "__main__":
    migrate()
