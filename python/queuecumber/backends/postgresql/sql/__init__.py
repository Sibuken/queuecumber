# SPDX-FileCopyrightText: Queuecumber contributors

"""Read-only diagnostics and administrator-managed grants."""

from importlib.resources import files

SCRIPTS = {
    "roles": "admin/roles.sql",
    "queue-waits": "diagnostics/queue_waits.sql",
    "queue-locks": "diagnostics/queue_locks.sql",
}


def script(name: str) -> str:
    """Load a named administrator script from the package."""
    return files(__package__).joinpath(SCRIPTS[name]).read_text(encoding="utf-8")
