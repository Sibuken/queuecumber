# SPDX-FileCopyrightText: Queuecumber contributors

"""Drive concurrent journal transactions for integration tests."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

if TYPE_CHECKING:
    from collections.abc import Callable


def connect() -> psycopg.Connection:
    """Connect to the isolated journal."""
    return psycopg.connect(
        os.environ["QUEUECUMBER_LISTEN_DSN"],
        autocommit=True,
        connect_timeout=3,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    )


# Commands return different JSON shapes.
def call(db: psycopg.Connection, op: str, **args: object) -> Any:  # noqa: ANN401
    """Apply a journal command and read its JSON result."""
    return db.execute("select queuecumber.apply(%s,%s)", (op, Jsonb(args))).fetchone()[
        0
    ]


def session(db: psycopg.Connection) -> str:
    """Register a worker session."""
    sid = str(uuid4())
    call(db, "register", session=sid, node="test", build="001")
    return sid


def race(*ops: Callable) -> list:
    """Run competing operations on independent connections."""
    barrier = Barrier(len(ops), timeout=5)

    def run(op: Callable) -> object:
        with connect() as c:
            barrier.wait()
            return op(c)

    with ThreadPoolExecutor(len(ops)) as pool:
        return list(pool.map(run, ops))


def claim(c: psycopg.Connection, s: str, pool: str = "workflow") -> dict:
    """Claim the next eligible command."""
    return call(c, "claim", session=s, pool=pool)


def finish(c: psycopg.Connection, j: dict, **out: object) -> dict:
    """Complete the claimed attempt."""
    return call(
        c,
        "finish",
        session=j["session"],
        token=j["token"],
        base=j["base"],
        out=out,
    )
