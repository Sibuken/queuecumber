# SPDX-FileCopyrightText: Queuecumber contributors

"""Build the business outbox independently of application migrations."""

from io import StringIO

from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.operations.ops import CreateIndexOp, CreateTableOp

from queuecumber.backends.postgresql.models import OutboxStart


def upgrade(operations: Operations) -> None:
    """Install the mapped table and index without changing application revisions."""
    table = OutboxStart.metadata.tables[OutboxStart.__tablename__]
    create = CreateTableOp.from_table(table)
    create.if_not_exists = True
    operations.invoke(create)
    for index in table.indexes:
        add_index = CreateIndexOp.from_index(index)
        add_index.if_not_exists = True
        operations.invoke(add_index)


def render() -> str:
    """Compile the same operations for the CLI's existing psycopg transaction."""
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    upgrade(Operations(context))
    return output.getvalue()
