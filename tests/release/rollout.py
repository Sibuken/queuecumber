# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-701. The same barriers apply to Compose and kind."""

import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from tests.release.lab import Lab, wait


def rollout(lab: Lab) -> None:
    """Switch worker builds while preserving active work."""
    sql = lab.one
    lab.up("a")
    lab.activate("a", 1)
    stop = Event()

    def feed() -> None:
        with lab.connection() as conn:
            while not stop.wait(0.5):
                lab.start("ping", conn)

    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(feed)
        try:
            long = lab.start("long")
            wait(
                lambda: sql(
                    "select count(*) from attempts where run_id=%s and "
                    "step_id<>'' and state='RUNNING'",
                    long,
                ),
            )
            lab.up("b", fail=True)
            lab.activate("b", 2, reject=True)
            assert sql("select build from deployments") == "a"
            lab.remove("b")
            lab.up("b")
            timer = lab.start("timer")
            retry = lab.start("retry")
            wait(
                lambda: sql(
                    "select count(*) from timers where run_id=%s and state='ARMED'",
                    timer,
                ),
            )
            wait(
                lambda: sql(
                    "select count(*) from steps where run_id=%s and state='RETRY_WAIT'",
                    retry,
                ),
            )
            sid = sql("select id from worker_sessions where build='a'")
            lab.activate("b", 2)
            assert (
                lab.cli("worker", "drain", "--session", str(sid), "--generation", "3")
                == '"DRAINING"'
            )
            assert (
                sql("select count(*) from attempts where generation=2 and build='a'")
                > 3
            )
            # Reproduce an earlier candidate with an incompatible catalog.
            lab.up("old")
            sql(
                "update worker_sessions set manifest='{}' where build='old' "
                "returning id",
            )
            lab.activate("old", 3, reject=True)
            assert sql("select generation from deployments") == 3
            wait(
                lambda: (
                    sql("select mode from worker_sessions where id=%s", sid)
                    == "DRAINED"
                ),
                975,
                2,
            )
            assert (
                sql(
                    "select count(*) from attempts where run_id=%s and "
                    "step_id<>'' and build='a' and state='DONE' and "
                    "ended_at-began_at>=interval '900 seconds'",
                    long,
                )
                == 1
            )
            assert (
                sql(
                    "select count(*) from attempts where run_id=%s and step_id<>''",
                    long,
                )
                == 1
            )
            for r in timer, retry:
                assert (
                    sql(
                        "select count(*) from attempts where run_id=%s and "
                        "step_id<>'' and build='b' and state='DONE'",
                        r,
                    )
                    == 1
                )
        finally:
            stop.set()
            future.result()
    wait(lambda: sql("select count(*) from runs where status<>'SUCCEEDED'") == 0)
    assert not sql("select count(*) from attempts where generation=3 and build<>'b'")
    print("AC-701", sql("select count(*) from runs"), "completed", flush=True)


if __name__ == "__main__":
    with Lab(sys.argv[1]) as lab:
        rollout(lab)
