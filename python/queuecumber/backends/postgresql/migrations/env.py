# SPDX-FileCopyrightText: Queuecumber contributors

"""Run Alembic inside the transaction that also publishes the application catalog."""

from alembic import context

context.configure(
    connection=context.config.attributes["connection"],
    version_table_schema="queuecumber",
)
with context.begin_transaction():
    context.run_migrations()
