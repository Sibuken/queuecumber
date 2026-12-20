# SPDX-FileCopyrightText: Queuecumber contributors

"""Measure safe work recovery with a free standby on each of twenty losses."""

import time

from bench.limits import RECOVERY_TARGET_SECONDS, RECOVERY_TRIALS
from bench.load import quantiles, record, resources
from tests.release.lab import Lab, wait


def recovery(lab: Lab) -> None:
    """Measure time to recover work after repeated worker loss."""
    resources(lab)
    delays = []
    lab.up("w0")
    lab.activate("w0", 1)
    for i in range(RECOVERY_TRIALS):
        current, next_build = f"w{i}", f"w{i + 1}"
        lab.up(next_build)
        run = lab.start("probe", workflow="cloud.recovery_probe.v1")
        wait(
            lambda run=run: lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' "
                "and state='RUNNING'",
                run,
            ),
        )
        start = time.monotonic()
        lab.compose(current, "kill")
        lab.activate(next_build, i + 2)
        wait(
            lambda run=run, next_build=next_build: lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' "
                "and build=%s",
                run,
                next_build,
            ),
            70,
            0.05,
        )
        elapsed = time.monotonic() - start
        wait(
            lambda run=run: (
                lab.one("select status from runs where run_id=%s", run) == "SUCCEEDED"
            ),
        )
        if (
            lab.one(
                "select count(*) from attempts where run_id=%s and step_id<>'' "
                "and state='DONE'",
                run,
            )
            != 1
        ):
            msg = "Expected exactly one completed activity after recovery"
            raise RuntimeError(msg)
        delays.append(elapsed)
        record(
            lab,
            "recovery.jsonl",
            {
                "run": run,
                "seconds": elapsed,
                "within_target": elapsed <= RECOVERY_TARGET_SECONDS,
            },
        )
        print(i, elapsed, flush=True)
        lab.remove(current)
    print("seconds", quantiles(delays), flush=True)


if __name__ == "__main__":
    with Lab() as lab:
        recovery(lab)
