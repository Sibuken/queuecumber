"""The journal owns its revision table. The application owns its outbox."""

from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, inspect
from sqlalchemy.schema import CreateSchema


def configuration() -> Config:
    config = Config()
    config.set_main_option(
        "script_location", "queuecumber.backends.postgresql:migrations"
    )
    return config


def upgrade(connection: Connection) -> None:
    schema = "queuecumber"
    if not inspect(connection).has_schema(schema):
        connection.execute(CreateSchema(schema))
    connection.exec_driver_sql("SET LOCAL search_path = queuecumber, pg_catalog")
    config = configuration()
    config.attributes["connection"] = connection
    command.upgrade(config, "head")
    # Workers negotiate the storage protocol independently of Alembic revisions.
    if connection.exec_driver_sql(
        "SELECT version FROM queuecumber.schema_version"
    ).scalars().all() != [1]:
        raise ValueError("unsupported schema")
