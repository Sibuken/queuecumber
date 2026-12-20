"""AC-704. The external-effect matrix is exercised by verify-001 and verify-002."""

import json
import subprocess
import time
from datetime import datetime, timedelta, timezone

from examples.release import empty
from queuecumber.scheduling import schedule_definition
from tests.release.lab import Lab, wait
from tests.support.postgres import call as apply


def inventory(lab, stage):
    rows = lab.db.execute(
        "select run_id::text,status,revision from runs order by run_id"
    ).fetchall()
    (lab.path / (stage + ".json")).write_text(json.dumps(rows))
    return {r[0] for r in rows}


def restore(lab):
    before = inventory(lab, "backup")
    dump = subprocess.check_output(
        ["docker", "exec", lab.name, "pg_dump", "-U", "postgres", "-Fc", "postgres"],
        timeout=60,
    )
    # No worker or outbound network on the recovery instance.
    node = lab.name + "-restore"
    lab.cmd(
        "docker",
        "run",
        "-d",
        "--rm",
        "--network",
        "none",
        "--name",
        node,
        "-e",
        "POSTGRES_PASSWORD",
        "postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd",
    )
    lab.callback(lab.cmd, "docker", "stop", "-t", "2", node)
    run = ["docker", "exec", "-i", node]
    wait(
        lambda: (
            "accepting connections"
            in lab.cmd(*run, "pg_isready", "-h", "127.0.0.1", check=False)
        )
    )
    subprocess.run(
        [
            *run,
            "pg_restore",
            "-U",
            "postgres",
            "--no-owner",
            "--no-acl",
            "--exit-on-error",
            "-d",
            "postgres",
        ],
        input=dump,
        check=True,
        timeout=60,
    )
    data = lab.cmd(
        *run, "psql", "-U", "postgres", "-Atc", "select run_id from queuecumber.runs"
    )
    assert set(data.splitlines()) == before
    print("restore", len(before), flush=True)


def faults(lab):
    sql = lab.one
    lab.up("a")
    lab.activate("a", 1)
    r = lab.start("recover")
    wait(
        lambda: sql("select count(*) from attempts where run_id=%s and step_id<>''", r)
    )
    token, sid, base = lab.db.execute(
        "select token,session_id::text,base_revision from attempts where run_id=%s and step_id<>''",
        (r,),
    ).fetchone()
    cid = lab.compose("a", "ps", "-q", "worker")
    lab.up("b")
    lab.cmd("docker", "network", "disconnect", lab.name, cid)
    try:
        lab.activate("b", 2)
        wait(
            lambda: sql(
                "select count(*) from attempts where run_id=%s and step_id<>'' and build='b'",
                r,
            ),
            65,
        )
    finally:
        lab.cmd("docker", "network", "connect", lab.name, cid, check=False)
    wait(lambda: sql("select status from runs where run_id=%s", r) == "SUCCEEDED", 90)
    prev = inventory(lab, "takeover")
    rev = sql("select revision from runs where run_id=%s", r)
    assert (
        apply(
            lab.db,
            "finish",
            session=sid,
            token=token,
            base=base,
            out={"success": "late"},
        )["status"]
        == "STALE"
    )
    assert sql("select revision from runs where run_id=%s", r) == rev
    assert (
        sql(
            "select count(*) from attempts where run_id=%s and state='DONE' and step_id<>''",
            r,
        )
        == 1
    )
    print("stale fenced", flush=True)

    def probe(path):
        return lab.compose(
            "b",
            "exec",
            "-T",
            "worker",
            "python",
            "-c",
            "import http.client as h;c=h.HTTPConnection('127.0.0.1',8080,timeout=3);c.request('GET','/"
            + path
            + "');print(c.getresponse().status)",
        )

    queued = lab.start("timer")
    wait(lambda: sql("select count(*) from timers where state='ARMED'"))
    count = sql("select count(*) from attempts")
    lab.cmd("docker", "pause", lab.name)
    then = time.monotonic()
    try:
        time.sleep(8)
        assert probe("readyz") == "503"
        time.sleep(max(0, 60 - (time.monotonic() - then)))
        assert probe("livez") == "200"
    finally:
        lab.cmd("docker", "unpause", lab.name)
    wait(lambda: probe("readyz") == "200")
    wait(lambda: sql("select status from runs where run_id=%s", queued) == "SUCCEEDED")
    assert sql("select count(*) from attempts") > count
    print("DB recovery", flush=True)
    restore(lab)
    definition = schedule_definition(
        "periodic",
        empty,
        "scheduled",
        tenant="test",
        interval=30,
        start=datetime.now(timezone.utc) + timedelta(seconds=10),
    )
    apply(
        lab.db,
        "schedule",
        namespace="cloud",
        tenant="test",
        name="periodic",
        definition=definition,
    )
    lab.db.execute("revoke insert,update on log_buffers from qc_worker")
    end = time.monotonic() + 900
    ids = set()
    while time.monotonic() < end:
        ids.add(lab.start("ping"))
        time.sleep(3)
    lab.db.execute("grant insert,update on log_buffers to qc_worker")
    wait(lambda: sql("select count(*) from log_buffers where incomplete"))
    wait(lambda: sql("select count(*) from runs where closed_at is null") == 0)
    assert prev | ids <= inventory(lab, "after")
    assert sql("select count(*) from schedule_slots") >= 29
    assert not sql("select count(*) from runs where status<>'SUCCEEDED'")
    assert not sql(
        "select count(*) from (select run_id from history where data->>'event'='WorkflowSucceeded' group by run_id having count(*)>1) x"
    )
    print("AC-704 passed", len(ids), flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        faults(lab)
