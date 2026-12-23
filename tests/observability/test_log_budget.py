# SPDX-FileCopyrightText: Queuecumber contributors

"""Exercise the shared log budget against an isolated PostgreSQL journal."""

from uuid import uuid4

from tests.observability.test_diagnostics import db


def test_ac603_pressure() -> None:
    with db() as c, c.transaction(force_rollback=True):
        c.execute("truncate log_buffers")
        c.execute("update retention set log_max_bytes=100,log_high=90,log_low=50")
        ids = []
        for i, status in enumerate(
            ["FAILED", "RUNNING", "CANCELLED", "SUCCEEDED", "SUCCEEDED"],
        ):
            aid, run = uuid4(), uuid4()
            ids.append(aid)
            active = status == "RUNNING"
            c.execute(
                """insert into runs
            (run_id,namespace,tenant,workflow,input,status,closed_at)
            select %s,'cloud','t',name,'{}',%s,case when %s then null else now() end
            from catalog where definition->>'kind'='workflow' limit 1""",
                (run, status, active),
            )
            c.execute("insert into steps(run_id,step_id) values (%s,'')", (run,))
            c.execute(
                """insert into attempts(attempt_id,run_id,step_id,lease_until,
            attempt_deadline,token,state) values(%s,%s,'',now(),now(),'{}',%s)""",
                (aid, run, "RUNNING" if active else "DONE"),
            )
            c.execute(
                """insert into log_buffers(attempt_id,last_batch_at,entries)
            values(%s,now()-interval '10 seconds'+ %s*interval '1 second',
              jsonb_build_array(repeat('x',16)))""",
                (aid, i),
            )

        def usage() -> tuple:
            return c.execute("select bytes,evicted,active from log_storage").fetchone()

        def step() -> bool:
            return c.execute("select evict_logs(clock_timestamp(),1)").fetchone()[0]

        def gone() -> set:
            return {
                r[0]
                for r in c.execute("select attempt_id from log_buffers where evicted")
            }

        total = usage()[1]
        assert usage()[0] == 100
        assert step()
        assert usage() == (80, total + 1, True)
        assert gone() == {ids[3]}
        assert step()
        assert gone() == set(ids[3:])
        for _ in range(8):
            if not step():
                break
        assert usage() == (40, total + 3, False)
        assert gone() == set(ids[2:])
        c.execute(
            """insert into log_buffers(attempt_id,entries) values(%s,'[1]')
            on conflict(attempt_id) do update set entries=excluded.entries
            where not log_buffers.evicted""",
            (ids[3],),
        )
        assert usage()[0] == 40
        c.execute("update log_buffers set entries='[1]' where attempt_id=%s", (ids[0],))
        assert usage()[0] == 23
        c.execute("delete from log_buffers where attempt_id=%s", (ids[0],))
        assert usage()[0] == 20
        c.execute("update retention set log_max_bytes=10")
        for _ in range(8):
            if not step():
                break
        assert ids[1] not in gone()
        assert usage()[0] == 20
