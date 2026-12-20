# SPDX-FileCopyrightText: Queuecumber contributors

"""Entry point for the PostgreSQL migrator used by the worker CLI."""

from .backends.postgresql.storage import migrate

if __name__ == "__main__":
    migrate()
