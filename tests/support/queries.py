# SPDX-FileCopyrightText: Queuecumber contributors

"""Read scoped run state and history for assertions."""

from typing import TYPE_CHECKING, Any, LiteralString

if TYPE_CHECKING:
    import psycopg


# The selected SQL column determines the type.
def one(db: psycopg.Connection, sql: LiteralString, *params: object) -> Any:  # noqa: ANN401
    """Read one value from a query."""
    return db.execute(sql, params).fetchone()[0]


def status(db: psycopg.Connection, r: str) -> str:
    """Read the status of a run."""
    return one(db, "select status from runs where run_id=%s", r)


def events(db: psycopg.Connection, r: str) -> list:
    """Read the ordered workflow history."""
    return one(
        db,
        "select jsonb_agg(data order by seq) from history where run_id=%s",
        r,
    )


def children(db: psycopg.Connection, r: str) -> list:
    """Read the child runs in submission order."""
    return one(
        db,
        "select array_agg(child::text order by ordinal) from children where parent=%s",
        r,
    )
