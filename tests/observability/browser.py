# SPDX-FileCopyrightText: Queuecumber contributors

"""Relay browser traffic to the test cluster on the Docker host."""

import os
import select
import socket
import socketserver
import sys
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from examples.snapshot.setup_manual import setup_manual


class Relay(socketserver.BaseRequestHandler):
    """Forward browser requests to the test server."""

    def handle(self) -> None:
        """Forward one incoming connection."""
        with socket.create_connection(("127.0.0.1", 8170)) as local:
            while ready := select.select([local, self.request], [], [], 80)[0]:
                for source in ready:
                    data = source.recv(65536)
                    if not data:
                        return
                    (local if source == self.request else self.request).sendall(data)


def seed(db: psycopg.Connection) -> None:
    """Populate the test journal with representative run histories."""
    setup_manual(db)
    queued = db.execute(
        """select apply('start',jsonb_build_object('run',gen_random_uuid(),
        'namespace','cloud','tenant','queue-test','key','deferred',
        'workflow','cloud.prepare_snapshot.v1','input',jsonb_build_object('volume_id','pending')))""",
    ).fetchone()[0]
    db.execute(
        "update commands set retry_at=now()+interval '1 hour' where run_id=%s",
        (queued,),
    )
    malicious = "<img src=x onerror=alert(1)>"
    for browser in ("chromium", "firefox"):
        anchor = db.execute(
            "select to_char(now() at time zone 'UTC','YYYY-MM-DD')",
        ).fetchone()[0]
        root = uuid4()
        db.execute(
            """
                insert into runs(run_id,namespace,tenant,workflow,input,status,
                    started_at,closed_at,revision)
                values(%s,'cloud',%s,'batch',%s,'SUCCEEDED','2026-01-01',
                    '2026-01-01 00:00:07',8)
                """,
            (root, browser, Jsonb([str(i) for i in range(100)])),
        )
        db.execute(
            """
                with made as (insert into runs(run_id,namespace,tenant,workflow,
                    input,status,eligible_at,started_at,closed_at)
                select gen_random_uuid(),'cloud',%s,'vm',to_jsonb(i::text),
                    case when i>=97 then 'FAILED' else 'SUCCEEDED' end,
                    '2026-01-01 00:00:01','2026-01-01 00:00:01',
                    '2026-01-01 00:00:07'
                from generate_series(0,99)i returning run_id,input,status)
                insert into children(parent,child,path,ordinal,outcome) select %s,
                    run_id,'vm/'||(input#>>'{}'),(input#>>'{}')::int,
                    to_jsonb(status) from made
                """,
            (browser, root),
        )
        db.execute(
            """
                insert into history(run_id,seq,at,data) select %s,i,
                    '2026-01-01'::timestamptz+(i-1)*interval '1 second',
                jsonb_build_object('event',case i when 1 then
                    'WorkflowStarted' when 8 then 'WorkflowSucceeded' else
                    'CommandRecorded' end) from generate_series(1,8)i
                """,
            (root,),
        )
        for step, label, bars in [
            ("A", malicious, [(0, 2), (5, 7)]),
            ("B", "Network", [(1, 6)]),
        ]:
            db.execute(
                "insert into steps(run_id,step_id,handler,state) values(%s,%s,"
                "'vm','DONE')",
                (root, step),
            )
            intervals = []
            for n, (a, b) in enumerate(bars, 1):
                aid = uuid4()
                db.execute(
                    """
                        insert into attempts(attempt_id,run_id,step_id,epoch,
                            lease_until,attempt_deadline,token,state,began_at,
                            ended_at)
                        values(%s,%s,%s,%s,now(),now(),'{}','DONE',now(),now())
                        """,
                    (aid, root, step, n),
                )

                def stamp(t: int, anchor: str = anchor) -> str:
                    return f"{anchor}T00:00:0{t}Z"

                if n > 1:
                    intervals.append(
                        {
                            "kind": "RETRY_WAIT",
                            "start_at": stamp(2),
                            "end_at": stamp(5),
                        },
                    )
                intervals.append(
                    {
                        "kind": "RUNNING",
                        "start_at": stamp(a),
                        "end_at": stamp(b),
                        "attempt_id": str(aid),
                        "outcome": "DONE",
                        **({"error_code": "UNAVAILABLE"} if n < len(bars) else {}),
                        "trace_id": aid.hex,
                        "build_id": "release-1",
                    },
                )
                db.execute(
                    "insert into log_buffers values(%s,now(),false,%s,"
                    "now()+interval '3 days')",
                    (
                        aid,
                        Jsonb(
                            [
                                {
                                    "entry_id": str(n),
                                    "timestamp": stamp(a),
                                    "level": "INFO",
                                    "message": malicious if n == 2 else "ready",
                                },
                            ],
                        ),
                    ),
                )
            db.execute(
                "insert into graph_nodes values(%s,%s,%s,'{}',%s,null)",
                (root, step, label, Jsonb(intervals)),
            )
        db.execute(
            """
                update runs set
                    started_at=started_at+(current_date-date '2026-01-01')
                    *interval '1 day',
                eligible_at=started_at+(current_date-date '2026-01-01')
                    *interval '1 day',
                closed_at=closed_at+(current_date-date '2026-01-01')
                    *interval '1 day' where tenant=%s
                """,
            (browser,),
        )
        db.execute(
            "update history set at=at+(current_date-date "
            "'2026-01-01')*interval '1 day' where run_id=%s",
            (root,),
        )
        db.execute(
            """
            with example as (
                insert into runs(run_id,namespace,tenant,workflow,input,status,
                    started_at)
                values(gen_random_uuid(),'cloud',%s,'cloud.prepare_snapshot.v1','{}',
                    'RUNNING',now())
                returning run_id
            ), step as (
                insert into steps(run_id,step_id,handler,state)
                select run_id,'delivery','cloud.prepare_snapshot.v1','RETRY_WAIT'
                from example returning run_id,step_id
            ), retry as (
                insert into commands(run_id,step_id,namespace,due_at,dispatch_no,
                    pool,registration)
                select s.run_id,s.step_id,'cloud',now()+interval '1 hour',2,
                    q.pool,q.registration from step s join commands q on q.run_id=%s
                returning run_id,step_id
            )
            insert into attempts(attempt_id,run_id,step_id,epoch,lease_until,
                attempt_deadline,token,state,ended_at,message)
            select gen_random_uuid(),run_id,step_id,1,now(),now(),'{}','DONE',now(),
                '{"outcome":{"failure":"RETRY_TEST"}}' from retry
            """,
            (browser, queued),
        )
        big = uuid4()
        db.execute(
            "insert into runs(run_id,namespace,tenant,workflow,input) "
            "values(%s,'cloud',%s,'batch','[]')",
            (big, browser),
        )
        db.execute(
            """
                with made as (insert into runs(run_id,namespace,tenant,workflow,
                    input)
                select gen_random_uuid(),'cloud',%s,'vm',to_jsonb(i) from
                    generate_series(1,2500)i returning run_id)
                insert into children(parent,child,path) select %s,run_id,
                    run_id::text from made
                """,
            (browser, big),
        )


def verify(db: psycopg.Connection) -> None:
    """Verify the expected state after the exercise."""
    for tenant in ("chromium", "firefox"):
        assert db.execute(
            "select input from runs where source_run is not null and tenant=%s "
            "and workflow='batch'",
            (tenant,),
        ).fetchall() == [(["97", "98", "99"],)]
        assert db.execute(
            """
                select x.input from runs x join
                    runs old on x.source_run=old.run_id
                where x.workflow='vm' and x.tenant=%s and old.status='FAILED' and
                    x.status='SUCCEEDED' order by x.input
                """,
            (tenant,),
        ).fetchall() == [("97",), ("98",), ("99",)]
        assert db.execute(
            "select count(*) from command_receipts where binding->>1='rerun' "
            "and binding->0->>'tenant'=%s",
            (tenant,),
        ).fetchone() == (1,)
        assert db.execute(
            "select count(*) from snapshot_example.manual_operations where actor=%s",
            (tenant,),
        ).fetchone() == (1,)


if __name__ == "__main__":
    if sys.argv[1] == "relay":
        # Container relay.
        with socketserver.ThreadingTCPServer(("0.0.0.0", 8180), Relay) as server:  # noqa: S104
            server.serve_forever()
    else:
        with psycopg.connect(
            os.environ["QUEUECUMBER_LISTEN_DSN"],
            options="-c search_path=queuecumber,public",
        ) as db:
            if sys.argv[1] == "seed":
                seed(db)
            elif sys.argv[1] == "gap":
                tenant = sys.argv[2]
                root = db.execute(
                    "select run_id from runs where workflow='batch' and "
                    "tenant=%s and revision=8",
                    (tenant,),
                ).fetchone()[0]
                db.execute("select pg_notify('qc_changes','')")
                db.commit()
                db.execute(
                    """
                        select emit(%s,'{"event":"Updated"}') from
                            generate_series(1,2)
                        """,
                    (root,),
                )
            elif sys.argv[1] == "reconnect":
                assert db.execute(
                    "select pg_terminate_backend(pid) from pg_stat_activity "
                    "where query='LISTEN qc_changes' and "
                    "datname=current_database()",
                ).fetchone() == (True,)
            elif sys.argv[1] == "identity":
                worker = db.execute(
                    "select id from worker_sessions where ready and "
                    "expires_at>now() and mode='SERVING' order by "
                    "registered_at desc limit 1",
                ).fetchone()
                assert worker
                pids = sorted(
                    p.parent.name
                    for p in Path("/proc").glob("[0-9]*/cmdline")
                    if b"queuecumber._runtime.executor" in p.read_bytes()
                )
                assert pids
                print(worker[0], pids)
            else:
                verify(db)
