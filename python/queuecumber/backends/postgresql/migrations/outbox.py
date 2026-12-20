"""Reusable Alembic operations for a business database with its own migration history."""

from io import StringIO

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql


def upgrade(operations: Operations) -> None:
    operations.create_table(
        "qc_starts",
        sa.Column("namespace", sa.Text(), primary_key=True),
        sa.Column("tenant", sa.Text(), primary_key=True),
        sa.Column("workflow", sa.Text(), primary_key=True),
        sa.Column("request_key", sa.Text(), primary_key=True),
        sa.Column("request", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.statement_timestamp(),
        ),
        sa.Column(
            "deadline",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("statement_timestamp() + interval '24 hours'"),
        ),
        sa.Column(
            "due",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.statement_timestamp(),
        ),
        sa.Column(
            "attempts", sa.BigInteger(), nullable=False, server_default=sa.text("0")
        ),
        sa.Column("accepted", sa.Uuid()),
        sa.Column("review", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("last_error", sa.Text()),
        if_not_exists=True,
    )
    operations.create_index(
        "qc_starts_due",
        "qc_starts",
        ["due"],
        postgresql_where=sa.text("accepted IS NULL AND NOT review"),
        if_not_exists=True,
    )


def render() -> str:
    """Compile the same operations for the CLI's existing psycopg transaction."""
    output = StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql", opts={"as_sql": True, "output_buffer": output}
    )
    upgrade(Operations(context))
    return output.getvalue()
