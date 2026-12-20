# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-404. Observe the SDK through independent DB and HTTP connections."""

import json
import sys
import time
from uuid import uuid4

from examples.lab.fakecloud import FakeCloud
from tests.support.postgres import call, connect
from tests.support.queries import one, status

with connect() as db:
    cloud = FakeCloud()
    if sys.argv[1] == "begin":
        db.execute(
            "truncate runs,request_keys,worker_sessions,turns,buckets,"
            "activations cascade",
        )
        db.execute("update deployments set build='001',generation=1")
        db.execute("update schedules set paused=true")
        cloud.request("reset")
        print(
            call(
                db,
                "start",
                run=str(uuid4()),
                workflow="guard",
                input="outage",
                tenant="t",
                namespace="cloud",
                key="offline",
            ),
        )
    elif sys.argv[1] == "offline":
        time.sleep(1.2)
        assert not one(db, "select count(*) from permits")
        assert cloud.request("stats")["create_calls"] == 0
        print("offline: no permits or calls")
    else:
        end = time.monotonic() + 15
        while status(db, sys.argv[2]) != "SUCCEEDED":
            if time.monotonic() > end:
                raise TimeoutError
            time.sleep(0.05)
        assert one(db, "select count(*) from permits where charged") == 1
        stats = cloud.request("stats")
        assert stats["create_calls"] == stats["resources_created"] == 1
        print(json.dumps(stats))
