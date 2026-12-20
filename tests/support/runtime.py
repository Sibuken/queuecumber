from uuid import uuid4

from psycopg.types.json import Jsonb

from tests.support.postgres import call as apply


def op(c, action, **j):
    return c.execute("select runtime(%s,%s)", (action, Jsonb(j))).fetchone()[0]


def start(c, value="ping"):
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
