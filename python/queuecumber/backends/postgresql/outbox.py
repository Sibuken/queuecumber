"""Transactional workflow starts for a separate business database."""

import argparse
import json
import sys
import time
from collections.abc import Callable
from typing import Any, LiteralString, cast

import psycopg
from psycopg.types.json import Jsonb
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from ...activity import InputT, T
from ...client import Client
from ...settings import OutboxSettings
from ...workflow import Handler
from .migrations.outbox import render


async def enqueue(
    session: AsyncSession,
    client: Client,
    workflow: Handler[InputT, T],
    value: InputT,
    *,
    key: str,
) -> None:
    if not key or not session.in_transaction():
        raise ValueError("transaction and request key required")
    req = client.start_request(workflow, value, idempotency_key=key, request_ttl=172800)
    result = await session.execute(
        text("""insert into qc_starts(namespace,tenant,workflow,request_key,request)
    values(:ns,:tenant,:workflow,:key,cast(:body as jsonb))
    on conflict(namespace,tenant,workflow,request_key) do update set request_key=excluded.request_key
    where qc_starts.request-'run'=excluded.request-'run' returning request_key"""),
        dict(
            ns=client.namespace,
            tenant=client.tenant,
            workflow=workflow.name,
            key=key,
            body=json.dumps(req),
        ),
    )
    if result.scalar_one_or_none() is None:
        raise ValueError("outbox key conflict")


def metrics(source: psycopg.Connection) -> dict[str, Any]:
    row = source.execute("""select count(*) filter(where not review), count(*) filter(where review),
    coalesce(extract(epoch from now()-min(created) filter(where not review)),0)::float
    from qc_starts where accepted is null""").fetchone()
    assert row
    return dict(pending=row[0], review=row[1], lag_seconds=row[2])


def relay(
    source: psycopg.Connection,
    target: psycopg.Connection,
    *,
    limit: int = 32,
    after_commit: Callable[[], None] | None = None,
) -> int:
    if not (
        source.autocommit
        and target.autocommit
        and source.info.transaction_status
        == target.info.transaction_status
        == psycopg.pq.TransactionStatus.IDLE
        and 1 <= limit <= 500
    ):
        raise ValueError(
            "independent idle autocommit connections and bounded batch required"
        )
    delivered = 0
    for _ in range(limit):
        # Lease a single intent. Never hold a source lock during remote I/O.
        row = source.execute("""with next as (
        select ctid from qc_starts where accepted is null and not review and (due<=now() or deadline<=now())
        order by due limit 1 for update skip locked)
        update qc_starts set due=now()+interval '60 seconds',attempts=attempts+1,
        review=deadline<=now() or deadline>created+interval '24 hours' or
          (request->>'ttl_ms')::bigint is distinct from 172800000
        where ctid in(select ctid from next)
        returning request,attempts,review""").fetchone()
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
                    "select queuecumber.apply('start',%s)", (Jsonb(request),)
                ).fetchone()
                assert result and result[0]
                accepted = result[0]
        except psycopg.Error as error:
            problem = error.sqlstate or type(error).__name__
            review = error.sqlstate in ("QC409", "P0001", "23505", "23503", "22023")
        else:
            if after_commit:
                after_commit()
        updated = source.execute(
            """update qc_starts set accepted=%s,last_error=%s,review=%s,
        due=now()+%s*interval '1 second'
        where namespace=%s and tenant=%s and workflow=%s and request_key=%s and attempts=%s and accepted is null""",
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
        source.execute(cast(LiteralString, render()))
        source.execute("""select namespace,tenant,workflow,request_key,request,created,
            deadline,due,attempts,accepted,review,last_error from qc_starts limit 0""")


def check_source(source: psycopg.Connection) -> None:
    if source.execute(
        "select 1 from pg_namespace where nspname='queuecumber'"
    ).fetchone():
        raise ValueError("QUEUECUMBER_OUTBOX_DSN points to a Queuecumber database")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="queuecumber outbox")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="Install qc_starts in the business database")
    commands.add_parser("status", help="Print pending, review and lag_seconds")
    delivery = commands.add_parser("relay", help="Forward a batch of at most 32 starts")
    delivery.add_argument(
        "--watch", action="store_true", help="Keep polling for new requests"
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
            assert dst
            with psycopg.connect(dst, autocommit=True, connect_timeout=5) as target:
                if not target.execute(
                    "select 1 where to_regprocedure('queuecumber.apply(text,jsonb)') is not null"
                ).fetchone():
                    raise ValueError("Missing workflow schema on QUEUECUMBER_DSN")
                while True:
                    count = relay(source, target)
                    if count or not args.watch:
                        print(json.dumps(dict(delivered=count)), flush=True)
                    if not args.watch:
                        return 0
                    if count < 32:
                        time.sleep(1)
    except psycopg.Error, ValueError:
        print(
            "Outbox command failed. Check database roles, separate DSNs and migrations.",
            file=sys.stderr,
        )
        return 1
