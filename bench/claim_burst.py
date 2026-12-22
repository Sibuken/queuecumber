# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Compare a polling connection with a fresh one after an idle queue."""

import json
from statistics import median
from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb

from bench.postgres import EXPLAIN, REPEATS
from tests.release.lab import Lab
from tests.support.postgres import call, claim, session

if TYPE_CHECKING:
    import psycopg


MAX_MEDIAN_BLOCKS = 1024


def measure(db: psycopg.Connection, sid: str, expected: str) -> dict:
    """Roll back every dispatch so both sessions see the same oldest job."""
    times = []
    blocks = []
    call(db, "pulse", session=sid)
    for _ in range(REPEATS):
        with db.transaction(force_rollback=True):
            plan = db.execute(
                EXPLAIN + "select queuecumber.apply('claim', %s)",
                (Jsonb({"session": sid, "pool": "workflow"}),),
            ).fetchone()[0][0]
            actual = db.execute(
                "select run_id::text from attempts where state='RUNNING'",
            ).fetchall()
            if actual != [(expected,)]:
                msg = f"Expected only {expected}, claimed {actual}"
                raise ValueError(msg)
            times.append(plan["Execution Time"])
            blocks.append(
                plan["Plan"]["Shared Hit Blocks"] + plan["Plan"]["Shared Read Blocks"],
            )
    return {
        "first_ms": times[0],
        "median_ms": median(times),
        "blocks": median(blocks),
        "ms": times,
    }


def main() -> None:
    """Exercise the normal plan cache on a fresh PostgreSQL 15 journal."""
    with Lab() as lab:
        results = {"postgres": lab.one("show server_version")}
        sid = session(lab.db)
        for _ in range(10):
            if claim(lab.db, sid):
                msg = "Expected an empty queue"
                raise ValueError(msg)
        with lab.connection() as producer:
            producer.execute("set statement_timeout='90s'")
            previous = 0
            for total in (5000, 13000):
                producer.execute(
                    """select queuecumber.apply('start',jsonb_build_object(
                    'namespace','cloud','tenant','test','workflow','cloud.empty.v1',
                    'run',gen_random_uuid(),'workflow_id',i::text,
                    'key',gen_random_uuid(),'input','x'))
                    from generate_series(%s::int,%s::int) i""",
                    (previous + 1, total),
                )
                count = producer.execute(
                    "select count(*) from commands where state='READY'",
                ).fetchone()[0]
                if count != total:
                    msg = f"Expected {total} ready commands, got {count}"
                    raise ValueError(msg)
                previous = total
                first = producer.execute(
                    "select run_id::text from commands where state='READY' "
                    "order by due_at,command_id limit 1",
                ).fetchone()[0]
                with lab.connection() as fresh:
                    results[str(total)] = {
                        "polling": measure(lab.db, sid, first),
                        "fresh": measure(fresh, sid, first),
                    }
        (lab.path / "claim-burst.json").write_text(json.dumps(results, indent=2) + "\n")

        for size in ("5000", "13000"):
            for name, result in results[size].items():
                if result["blocks"] > MAX_MEDIAN_BLOCKS:
                    msg = f"{size} {name} exceeded {MAX_MEDIAN_BLOCKS} shared blocks"
                    raise ValueError(msg)


if __name__ == "__main__":
    main()
