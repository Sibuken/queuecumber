# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Compare PostgreSQL scheduler lookups on a disposable journal."""

import json
from statistics import median
from typing import TYPE_CHECKING

from psycopg.types.json import Jsonb

from tests.release.lab import Lab
from tests.support.postgres import call, claim, session

if TYPE_CHECKING:
    from typing import LiteralString

# Only the command arm of apply('delay'). Keep the other deadlines out of the
# comparison so that a timer or lease cannot mask a wrong command timestamp.
BASELINE = """
select min(greatest(q.due_at, q.retry_at))::text
from commands q join runs y using(run_id)
join worker_sessions u on u.id=%s and u.active and u.queue=q.queue
where q.state='READY'
and q.pool in (select jsonb_array_elements_text(%s))
and blocked(y) is null
"""
INDEXED = "select wake::text from ready_at(%s,%s)"
EXPLAIN = "explain (analyze, buffers, timing off, format json) "
REPEATS = 7


def seed(lab: Lab) -> None:
    """Approximate the observed backlog with wide inputs and retained history."""
    lab.db.execute("""
        insert into runs(run_id,namespace,tenant,workflow,input,status,closed_at)
        select gen_random_uuid(),'cloud','test','cloud.empty.v1',
            to_jsonb(repeat('x',1022)), 'SUCCEEDED', now()
        from generate_series(1,35000)
    """)
    lab.db.execute("""
        select queuecumber.apply('start',jsonb_build_object(
            'namespace','cloud','tenant','test','workflow','cloud.empty.v1',
            'run',gen_random_uuid(),'workflow_id',i::text,
            'key',gen_random_uuid(),'input',repeat('x',1022)))
        from generate_series(1,5000) i
    """)
    lab.db.execute("""
        update commands q set due_at=now()-interval '2 hours'
            +r.workflow_id::int*interval '1 second'
        from runs r where q.run_id=r.run_id
    """)
    lab.db.execute("analyze runs, steps, commands, worker_sessions")


def block_head(lab: Lab) -> None:
    """Make the first four commands ineligible for four different reasons."""
    lab.db.execute("""
        update runs set resource_key='disk',lock_ticket=workflow_id::int
        where workflow_id in ('1','2')
    """)
    lab.db.execute("insert into quotas values('cloud','exports','shop',1)")
    lab.db.execute("""
        insert into reservations select 'cloud','exports','shop',run_id
        from runs where workflow_id='1'
    """)
    lab.db.execute("""
        update runs set quota_name='exports',quota_key='shop' where workflow_id='3'
    """)
    lab.db.execute("""
        update commands q set queue='other'
        from runs r where q.run_id=r.run_id and r.workflow_id='1'
    """)
    lab.db.execute("""
        update commands q set retry_at=now()+interval '1 hour'
        from runs r where q.run_id=r.run_id and r.workflow_id='4'
    """)


def calls(lab: Lab) -> int:
    """Use transaction-local counters without resetting shared statistics."""
    return lab.one("""
        select coalesce(sum(calls),0)::bigint from pg_stat_xact_user_functions
        where schemaname='queuecumber' and funcname='blocked'
    """)


def measure(
    lab: Lab,
    query: LiteralString,
    sid: str,
    pools: list[str],
    expected: str | None,
) -> dict:
    """Verify the timestamp and retain the plan and all warm execution times."""
    params = (sid, Jsonb(pools))
    actual = lab.one(query, *params)
    if actual != expected:
        msg = f"Expected {expected} for {pools}, got {actual}"
        raise ValueError(msg)
    before = calls(lab)
    plans = [lab.one(EXPLAIN + query, *params)[0] for _ in range(REPEATS)]
    count = calls(lab) - before
    times = [plan["Execution Time"] for plan in plans]
    return {
        "execution_ms": times,
        "median_ms": median(times),
        "blocked_calls_per_query": count / REPEATS,
        "shared_blocks": median(
            p["Plan"]["Shared Hit Blocks"] + p["Plan"]["Shared Read Blocks"]
            for p in plans
        ),
        "plan": plans[-1],
    }


def check_claim(lab: Lab, sid: str, expected: str) -> None:
    """Check actual dispatch on the same queue, rolling back every attempt."""
    with lab.db.transaction(force_rollback=True):
        call(lab.db, "pulse", session=sid)
        if claim(lab.db, sid, "async_io"):
            msg = "An unrelated pool claimed a workflow"
            raise ValueError(msg)
        result = claim(lab.db, sid)
        actual = lab.one(
            "select workflow_id from runs where run_id=%s",
            result["token"]["run_id"],
        )
        if actual != expected:
            msg = f"Expected workflow {expected}, claimed {actual}"
            raise ValueError(msg)


def compare(lab: Lab, sid: str, *, blocked: bool) -> dict:
    """Compare the same snapshots with and without the experimental index."""
    first = lab.one(
        "select (now()-interval '2 hours'+%s*interval '1 second')::text",
        5 if blocked else 1,
    )
    cases = {
        "busy": (["workflow"], first),
        "other_pools": (["async_io", "blocking_io", "isolated"], None),
        "duplicate_slots": (["workflow", "async_io", "workflow"], first),
        "no_slots": ([], None),
    }
    check_claim(lab, sid, "5" if blocked else "1")
    results = {}
    # Reconstruct the old plan on this disposable database only. The savepoint
    # restores the index before the actual migration is measured.
    with lab.db.transaction(force_rollback=True):
        lab.db.execute("drop index queuecumber.ready_wakeup")
        for name, (pools, expected) in cases.items():
            results[name] = {
                "baseline": measure(lab, BASELINE, sid, pools, expected),
            }
    for name, (pools, expected) in cases.items():
        results[name]["indexed"] = measure(lab, INDEXED, sid, pools, expected)
        before = calls(lab)
        delay = call(lab.db, "delay", session=sid, free=pools)
        checks = calls(lab) - before
        expected_checks = 2 if blocked and expected else 0
        if delay != (1 if expected else 5000) or checks != expected_checks:
            msg = f"{name} returned delay {delay} with {checks} eligibility checks"
            raise ValueError(msg)
    return results


def main() -> None:
    """Run only on the private PostgreSQL instance created by this lab."""
    with Lab() as lab, lab.db.transaction(force_rollback=True):
        sid = session(lab.db)
        seed(lab)
        data = {
            "postgres": lab.one("show server_version"),
            "plain": compare(lab, sid, blocked=False),
        }
        block_head(lab)
        data["constrained"] = compare(lab, sid, blocked=True)
        (lab.path / "scheduler.json").write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
