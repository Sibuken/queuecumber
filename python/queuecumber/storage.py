"""Install schema and publish the local catalog in one transaction."""

import os
from typing import LiteralString, cast

import psycopg
from psycopg.types.json import Jsonb

from .registry import get_app
from .resources import resource


def migrate() -> None:
    app = get_app()

    with (
        psycopg.connect(
            os.environ["QUEUECUMBER_LISTEN_DSN"], connect_timeout=5
        ) as conn,
        conn.transaction(),
    ):
        conn.execute("select pg_advisory_xact_lock(17439001)")
        # Share the install lock with outbox.migrate even when roles use different search paths.
        if conn.execute("""select 1 from pg_catalog.pg_tables
            where tablename='qc_starts' and not exists (
                select from pg_catalog.pg_tables
                where schemaname='queuecumber' and tablename='schema_version'
            ) limit 1""").fetchone():
            raise ValueError(
                "Refusing to install worker tables in the business outbox database"
            )
        for revision in range(1, 8):
            sql = resource("migrations", f"{revision:03d}.sql")
            conn.execute(cast(LiteralString, sql))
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
