# SPDX-FileCopyrightText: Queuecumber contributors

"""Run a registered Python callback on the connection that accepts its start."""

import json
import sys
from contextlib import redirect_stdout
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from queuecumber.codec import typed
from queuecumber.settings import cluster_dsn

from .registry import get_app

if TYPE_CHECKING:
    from queuecumber.app import App


def _submit(app: App, c: psycopg.Connection[dict[str, Any]], args: dict) -> dict:
    name = args["binding"][2]
    binding, key = Jsonb(args["binding"]), args["key"]
    fields, user = args["fields"], args["actor"]
    run, receipt = fields["run"], fields["key"]
    c.execute(
        "select pg_advisory_xact_lock(hashtextextended("
        "jsonb_build_array(%s::jsonb,%s::text)::text,7))",
        (binding, key),
    )
    if c.execute(
        "select 1 from audit where binding=%s and request_hashes ? %s",
        (binding, key),
    ).fetchone():
        return {"existing": True}

    handler = app.handlers.get(name)
    if (
        not handler
        or handler.registration != fields["registration"]
        or not c.execute(
            "select 1 from catalog where name=%s and registration_id=%s "
            "and definition->>'kind'='workflow'",
            (name, handler.registration),
        ).fetchone()
    ):
        return {"error": "registration"}
    hook = app.manual_starts.get(name)
    if hook is None:
        return {"error": "disabled"}
    try:
        value = typed(handler.input, fields["input"], decode=True)
    except KeyError, ValueError, TypeError:
        return {"error": "schema"}
    if handler.deduplication_key:
        fields["dedup"] = handler.deduplication_key(value)
    row = c.execute("select apply('start',%s) as id", (Jsonb(fields),)).fetchone()
    if not row:
        msg = "Missing start result"
        raise RuntimeError(msg)
    created = row["id"] == run
    if created:
        hook(c, run, user, value)
    accepted = args["created" if created else "joined"]
    result = dict(accepted["response"], run_id=row["id"])
    c.execute(
        "insert into audit(decision,actor,reason,outcome,binding,request_hashes,"
        "status,response) values(%s,%s,%s,%s,%s,%s,%s,%s)",
        (
            receipt,
            user,
            args["reason"],
            result["outcome"],
            binding,
            Jsonb({key: bytes(args["fingerprint"]).hex()}),
            accepted["status"],
            Jsonb(result),
        ),
    )
    return {"run_id": row["id"]}


def start(app: App, args: dict) -> dict:
    """Commit the start, application change and receipt together or roll back."""
    try:
        with psycopg.Connection[dict[str, Any]].connect(
            cluster_dsn(args["dsn_env"]).get_secret_value(),
            connect_timeout=2,
            application_name="qc-manual",
            row_factory=dict_row,
            options=(
                "-c search_path=queuecumber,pg_catalog "
                "-c statement_timeout=3000 -c timezone=UTC"
            ),
        ) as connection:
            return _submit(app, connection, args)
    except psycopg.OperationalError:
        return {"error": "unavailable"}
    except psycopg.IntegrityError, psycopg.errors.RaiseException:
        return {"error": "constraint"}
    except psycopg.DataError:
        return {"error": "schema"}


if __name__ == "__main__":
    if sys.argv[1:] != ["start"]:
        raise SystemExit(2)
    with redirect_stdout(sys.stderr):
        result = start(get_app(), json.load(sys.stdin))
    json.dump(result, sys.stdout, allow_nan=False)
