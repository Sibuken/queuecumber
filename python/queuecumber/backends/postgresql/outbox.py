# SPDX-FileCopyrightText: Queuecumber contributors

"""Transactional workflow starts for a separate business database."""

import argparse
import json
import sys
import time
from typing import TYPE_CHECKING, Any, LiteralString, cast

import psycopg
from psycopg.types.json import Jsonb
from sqlalchemy import text

from queuecumber.settings import OutboxSettings

from .migrations.outbox import render

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.ext.asyncio import AsyncSession

    from queuecumber.activity import InputT, T
    from queuecumber.client import Client
    from queuecumber.workflow import Handler


DEFAULT_BATCH_SIZE = 32
MAX_BATCH_SIZE = 500


async def enqueue(
    session: AsyncSession,
    client: Client,
    workflow: Handler[InputT, T],
    value: InputT,
    *,
    key: str,
) -> None:
    """Insert a start intent in the business transaction."""
    if not key or not session.in_transaction():
        msg = "transaction and request key required"
        raise ValueError(msg)
    req = client.start_request(workflow, value, idempotency_key=key, request_ttl=172800)
    result = await session.execute(
        text("""
            insert into qc_starts(namespace,tenant,workflow,request_key,request)
            values(:ns,:tenant,:workflow,:key,cast(:body as jsonb))
            on conflict(namespace,tenant,workflow,request_key)
                do update set request_key=excluded.request_key
            where qc_starts.request-'run'=excluded.request-'run' returning
                request_key
            """),
        {
            "ns": client.namespace,
            "tenant": client.tenant,
            "workflow": workflow.name,
            "key": key,
            "body": json.dumps(req),
        },
    )
    if result.scalar_one_or_none() is None:
        msg = "outbox key conflict"
        raise ValueError(msg)


def metrics(source: psycopg.Connection) -> dict[str, Any]:
    """Read pending counts and the age of the oldest deliverable intent."""
    row = source.execute("""
        select count(*) filter(where not review), count(*) filter(where review),
        coalesce(extract(epoch from now()-min(created) filter(where not review)),
            0)::float
        from qc_starts where accepted is null
        """).fetchone()
    if row is None:
        msg = "Missing outbox aggregate"
        raise RuntimeError(msg)
    return {"pending": row[0], "review": row[1], "lag_seconds": row[2]}


def relay(
    source: psycopg.Connection,
    target: psycopg.Connection,
    *,
    limit: int = DEFAULT_BATCH_SIZE,
    after_commit: Callable[[], None] | None = None,
) -> int:
    """Lease and deliver a bounded batch of start intents."""
    if not (
        source.autocommit
        and target.autocommit
        and source.info.transaction_status
        == target.info.transaction_status
        == psycopg.pq.TransactionStatus.IDLE
        and 1 <= limit <= MAX_BATCH_SIZE
    ):
        msg = "independent idle autocommit connections and bounded batch required"
        raise ValueError(msg)
    delivered = 0
    for _ in range(limit):
        # Lease a single intent. Never hold a source lock during remote I/O.
        row = source.execute("""
            with next as (
            select ctid from qc_starts where accepted is null and not review and
                (due<=now() or deadline<=now())
            order by due limit 1 for update skip locked)
            update qc_starts set due=now()+interval '60 seconds',
                attempts=attempts+1,
            review=deadline<=now() or deadline>created+interval '24 hours' or
            (request->>'ttl_ms')::bigint is distinct from 172800000
            where ctid in(select ctid from next)
            returning request,attempts,review
            """).fetchone()
        if not row:
            break
        request, attempt, review = row
        if review:
            continue
        accepted = None
        problem = None
        try:
            with target.transaction():
                target.execute("set local statement_timeout='10s'")
                result = target.execute(
                    "select queuecumber.apply('start',%s)",
                    (Jsonb(request),),
                ).fetchone()
                if not result or not result[0]:
                    msg = "Journal returned no run ID"
                    raise RuntimeError(msg)
                accepted = result[0]
        except psycopg.Error as error:
            problem = error.sqlstate or type(error).__name__
            review = error.sqlstate in ("QC409", "P0001", "23505", "23503", "22023")
        else:
            if after_commit:
                after_commit()
        updated = source.execute(
            """
                update qc_starts set accepted=%s,last_error=%s,review=%s,
                due=now()+%s*interval '1 second'
                where namespace=%s and tenant=%s and workflow=%s and
                    request_key=%s and attempts=%s and accepted is null
                """,
            (
                accepted,
                problem,
                review,
                min(300, 2 ** min(9, attempt)),
                request["namespace"],
                request["tenant"],
                request["workflow"],
                request["key"],
                attempt,
            ),
        )
        if accepted:
            delivered += updated.rowcount
    return delivered


def migrate(source: psycopg.Connection) -> None:
    """Install only the transactional outbox in the application's search path."""
    with source.transaction():
        source.execute("select pg_advisory_xact_lock(17439001)")
        check_source(source)
        source.execute(cast("LiteralString", render()))
        source.execute("""select namespace,tenant,workflow,request_key,request,created,
            deadline,due,attempts,accepted,review,last_error from qc_starts limit 0""")


def check_source(source: psycopg.Connection) -> None:
    """Verify the connection points to a business database."""
    if source.execute(
        "select 1 from pg_namespace where nspname='queuecumber'",
    ).fetchone():
        msg = "QUEUECUMBER_OUTBOX_DSN points to a Queuecumber database"
        raise ValueError(msg)


def _deliver(source: psycopg.Connection, dst: str, *, watch: bool) -> int:
    with psycopg.connect(dst, autocommit=True, connect_timeout=5) as target:
        if not target.execute(
            "select 1 where to_regprocedure('queuecumber.apply(text,"
            "jsonb)') is not null",
        ).fetchone():
            msg = "Missing workflow schema on QUEUECUMBER_DSN"
            raise ValueError(msg)
        while True:
            count = relay(source, target)
            if count or not watch:
                print(json.dumps({"delivered": count}), flush=True)
            if not watch:
                return 0
            if count < DEFAULT_BATCH_SIZE:
                time.sleep(1)


def main(argv: list[str] | None = None) -> int:
    """Install, inspect or run the transactional outbox."""
    parser = argparse.ArgumentParser(prog="queuecumber outbox")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="Install qc_starts in the business database")
    commands.add_parser("status", help="Print pending, review and lag_seconds")
    delivery = commands.add_parser("relay", help="Forward a batch of at most 32 starts")
    delivery.add_argument(
        "--watch",
        action="store_true",
        help="Keep polling for new requests",
    )
    args = parser.parse_args(argv)
    settings = OutboxSettings()
    src = settings.outbox_dsn.get_secret_value() if settings.outbox_dsn else None
    dst = settings.dsn.get_secret_value() if settings.dsn else None
    if not src or not src.strip():
        print("Set QUEUECUMBER_OUTBOX_DSN for the business database", file=sys.stderr)
        return 1
    if args.command == "relay" and (not dst or not dst.strip()):
        print("Set QUEUECUMBER_DSN for the workflow database", file=sys.stderr)
        return 1
    try:
        with psycopg.connect(src, autocommit=True, connect_timeout=5) as source:
            if args.command == "migrate":
                migrate(source)
                return 0
            check_source(source)
            if args.command == "status":
                print(json.dumps(metrics(source)))
                return 0
            return _deliver(source, dst, watch=args.watch) if dst else 1
    except psycopg.Error, ValueError:
        print(
            "Outbox command failed. Check database roles, separate DSNs and "
            "migrations.",
            file=sys.stderr,
        )
        return 1
