"""Measure safe work recovery with a free standby on each of twenty losses."""

import time

from bench.load import quantiles, record, resources
from tests.release.lab import Lab, wait


def recovery(lab):
    resources(lab)
    delays = []
    lab.up("w0")
    lab.activate("w0", 1)
    for i in range(20):
        current, next_build = f"w{i}", f"w{i + 1}"
        lab.up(next_build)
        run = lab.start("probe", workflow="cloud.recovery_probe.v1")
        wait(
            lambda: lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' and state='RUNNING'",
                run,
            )
        )
        start = time.monotonic()
        lab.compose(current, "kill")
        lab.activate(next_build, i + 2)
        wait(
            lambda: lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' and build=%s",
                run,
                next_build,
            ),
            70,
            0.05,
        )
        elapsed = time.monotonic() - start
        wait(
            lambda: (
                lab.one("select status from runs where run_id=%s", run) == "SUCCEEDED"
            )
        )
        assert (
            lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' and state='DONE'",
                run,
            )
            == 1
        )
        delays.append(elapsed)
        record(
            lab,
            "recovery.jsonl",
            dict(run=run, seconds=elapsed, within_target=elapsed <= 40),
        )
        print(i, elapsed, flush=True)
        lab.remove(current)
    print("seconds", quantiles(delays), flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        recovery(lab)
