"""AC-301/306. Two builds, no local state in common."""

import sys
import time
import json
from uuid import uuid4
from examples.fakecloud import FakeCloud
from tests.integration.test_storage import connect, call


def until(fn):
    end = time.monotonic() + 20
    while time.monotonic() < end:
        if value := fn():
            return value
        time.sleep(0.05)
    raise TimeoutError()


with connect() as db:

    def one(sql, *args):
        return db.execute(sql, args).fetchone()[0]

    if sys.argv[1] == "begin":
        r = call(
            db,
            "start",
            run=str(uuid4()),
            namespace="cloud",
            tenant="disk",
            key="request",
            workflow="switch",
            input="vol",
        )
        until(
            lambda: one(
                "select count(*) from steps where run_id=%s and state='RETRY_WAIT'", r
            )
        )
        assert FakeCloud().request("stats")["create_calls"] == 1
        print(r)
    elif sys.argv[1] == "ready":
        until(
            lambda: one(
                "select count(*) from worker_sessions where build='next' and ready"
            )
        )
    else:
        r = sys.argv[2]
        deadline = one("select deadline_at from runs where run_id=%s", r)
        db.execute(
            "update commands set due_at=now() where run_id=%s and state='READY'", (r,)
        )
        until(lambda: one("select status='SUCCEEDED' from runs where run_id=%s", r))
        assert deadline == one("select deadline_at from runs where run_id=%s", r)
        assert one(
            "select deadline_at-started_at=interval '20 min' from runs where run_id=%s",
            r,
        )
        assert one(
            "select array_agg(build order by epoch) from attempts where run_id=%s and step_id='s3'",
            r,
        ) == ["001", "next"]
        stats = FakeCloud().request("stats")
        assert (
            stats["create_calls"],
            stats["status_calls"],
            stats["resources_created"],
        ) == (1, 2, 1)
        print(
            json.dumps(
                dict(stats=stats, deadline=str(deadline), builds=["001", "next"])
            )
        )
