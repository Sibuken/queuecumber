import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb


def connect():
    return psycopg.connect(
        os.environ["QUEUECUMBER_LISTEN_DSN"],
        autocommit=True,
        connect_timeout=3,
        options="-c search_path=queuecumber,public -c statement_timeout=5000",
    )


def call(db, op, **args):
    return db.execute("select queuecumber.apply(%s,%s)", (op, Jsonb(args))).fetchone()[
        0
    ]


def session(db):
    sid = str(uuid4())
    call(db, "register", session=sid, node="test", build="001")
    return sid


def race(*ops):
    barrier = Barrier(len(ops), timeout=5)

    def run(op):
        with connect() as c:
            barrier.wait()
            return op(c)

    with ThreadPoolExecutor(len(ops)) as pool:
        return list(pool.map(run, ops))


def claim(c, s, pool="workflow"):
    return call(c, "claim", session=s, pool=pool)


def finish(c, j, **out):
    return call(
        c, "finish", session=j["session"], token=j["token"], base=j["base"], out=out
    )
