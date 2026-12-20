# SPDX-FileCopyrightText: Queuecumber contributors

"""Submit runtime commands to the test journal."""

from typing import TYPE_CHECKING, Any
from uuid import uuid4

from psycopg.types.json import Jsonb

from tests.support.postgres import call as apply

if TYPE_CHECKING:
    import psycopg


# Runtime actions return different JSON shapes.
def op(c: psycopg.Connection, action: str, **j: object) -> Any:  # noqa: ANN401
    """Apply a runtime command to the journal."""
    return c.execute("select runtime(%s,%s)", (action, Jsonb(j))).fetchone()[0]


def start(c: psycopg.Connection, value: object = "ping") -> str:
    """Submit work to the test deployment."""
    return apply(
        c,
        "start",
        namespace="cloud",
        tenant="test",
        workflow="cloud.work.v1",
        run=str(uuid4()),
        key=str(uuid4()),
        input=value,
    )
