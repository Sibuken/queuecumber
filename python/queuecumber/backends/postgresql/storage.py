# SPDX-FileCopyrightText: Queuecumber contributors

"""Install schema and publish the local catalog in one transaction."""

import psycopg
from psycopg.types.json import Jsonb
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from queuecumber.registry import get_app
from queuecumber.settings import ListenerSettings, application_settings

from .migrations import upgrade


def migrate() -> None:
    """Install the journal and publish the application catalog."""
    app = get_app()

    settings = ListenerSettings()
    engine = create_engine(
        "postgresql+psycopg://",
        creator=lambda: psycopg.connect(
            settings.listen_dsn.get_secret_value(),
            connect_timeout=5,
        ),
        poolclass=NullPool,
    )
    with engine.begin() as connection:
        connection.exec_driver_sql("select pg_advisory_xact_lock(17439001)")
        # Share the install lock with outbox.migrate even when roles use different
        # search paths.
        if connection.exec_driver_sql("""select 1 from pg_catalog.pg_tables
            where tablename='qc_starts' and not exists (
                select from pg_catalog.pg_tables
                where schemaname='queuecumber' and tablename='schema_version'
            ) limit 1""").fetchone():
            msg = "Refusing to install worker tables in the business outbox database"
            raise ValueError(msg)
        upgrade(connection)
        for h in app.handlers.values():
            connection.exec_driver_sql(
                "insert into catalog values(%s,%s,%s) on conflict do nothing",
                (h.name, Jsonb(h.definition), h.registration),
            )
            if connection.exec_driver_sql(
                "select definition from catalog where name=%s",
                (h.name,),
            ).fetchone() != (h.definition,):
                msg = "registration conflict"
                raise ValueError(msg)

        for name, policy in app.rates.items():
            connection.exec_driver_sql(
                "insert into rate_policies values(%s,%s,%s) on conflict do nothing",
                (name, policy["rate"], policy["burst"]),
            )
            if not connection.exec_driver_sql(
                "select 1 from rate_policies where policy=%s and rate=%s and burst=%s",
                (name, policy["rate"], policy["burst"]),
            ).fetchone():
                msg = "rate conflict"
                raise ValueError(msg)
        for definition in app.schedules.values():
            connection.exec_driver_sql(
                "select publish_schedule(%s,%s)",
                (Jsonb(definition), application_settings().build),
            )
