# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Paired windows around a worker loss in the six-hour lab."""

import re
from statistics import fmean
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

WINDOW = 20


def mib(usage: str) -> float:
    """Convert a Docker memory reading to MiB."""
    match = re.fullmatch(
        r"([0-9.]+)(B|KiB|MiB|GiB|TiB)",
        usage.split("/", maxsplit=1)[0].strip(),
    )
    if not match:
        msg = f"Unknown memory format Docker {usage}"
        raise ValueError(msg)
    return (
        float(match[1])
        * {"B": 2**-20, "KiB": 2**-10, "MiB": 1, "GiB": 1024, "TiB": 1024**2}[match[2]]
    )


def _workers(offsets: dict, fault: dict) -> tuple[str, str]:
    transition = offsets[0]
    if transition["at"] < fault["at"]:
        msg = "Missing sample immediately after worker loss"
        raise ValueError(msg)
    lost = fault["lost"]
    if len(transition["workers"]) != 1:
        msg = "Expected one worker after loss"
        raise ValueError(msg)
    kept = transition["workers"][0]["Container"]
    if lost == kept:
        msg = "Stopped worker is still active"
        raise ValueError(msg)
    for offset, row in offsets.items():
        expected = {lost, kept} if offset < 0 else {kept}
        ids = [worker["Container"] for worker in row["workers"]]
        if len(ids) != len(expected) or set(ids) != expected:
            msg = f"Worker set changed at minute {offset:+d}"
            raise ValueError(msg)
    return lost, kept


def impact(data: list[dict], fault: dict, missing: list[str]) -> str:
    """Compare matched resource windows around worker loss."""
    offsets = {}
    for row in data:
        offset = round((row["at"] - fault["at"]) / 60)
        if abs(offset) <= WINDOW:
            if offset in offsets:
                msg = "Duplicate measurement in the worker loss window"
                raise ValueError(msg)
            offsets[offset] = row
    if len(offsets) != 2 * WINDOW + 1:
        missing.append(f"Worker loss — samples {len(offsets)} of {2 * WINDOW + 1}")
        return ""
    lost, kept = _workers(offsets, fault)
    transition = offsets[0]
    before = [offsets[i] for i in range(-WINDOW, 0)]
    after = [offsets[i] for i in range(1, WINDOW + 1)]
    lines = [
        "## Worker loss",
        (
            f"Stopped `{lost[:12]}`, remaining `{kept[:12]}`. "
            f"First sample after {transition['at'] - fault['at']:.2f} s, "
            f"queue {transition['queue']}, connections {transition['connections']}."
        ),
        (
            f"Using {WINDOW} one-minute samples on each side. The first "
            "sample after shutdown is excluded from both intervals. "
            "Values are averages unless indicated otherwise. Change in CPU is in "
            "percentage points."
        ),
        "Metric | Before | After | Difference\n---|---:|---:|---:",
    ]

    def add(label: str, measure: Callable, aggregate: Callable = fmean) -> None:
        left, right = (
            aggregate(measure(row) for row in window) for window in (before, after)
        )
        lines.append(f"{label} | {left:.2f} | {right:.2f} | {right - left:+.2f}")

    def total(
        row: dict,
        key: str,
        convert: Callable,
        *,
        only_kept: bool = False,
    ) -> float:
        return sum(
            convert(w[key])
            for w in row["workers"]
            if not only_kept or w["Container"] == kept
        )

    def cpu(value: str) -> float:
        return float(value.removesuffix("%"))

    add("Workers", lambda r: len(r["workers"]))
    add("Group CPU, %", lambda r: total(r, "CPUPerc", cpu))
    add(
        "CPU of surviving worker, %",
        lambda r: total(r, "CPUPerc", cpu, only_kept=True),
    )
    add("Docker memory, MiB", lambda r: total(r, "MemUsage", mib))
    add(
        "Surviving worker memory, MiB",
        lambda r: total(r, "MemUsage", mib, only_kept=True),
    )
    if all("rss_kib" in w for row in before + after for w in row["workers"]):
        add("Total RSS, MiB", lambda r: total(r, "rss_kib", float) / 1024)
    else:
        lines.append("Total RSS, MiB | — | — | —")
    add("PostgreSQL connections", lambda r: r["connections"])
    add("Ready commands", lambda r: r["queue"])
    add("Peak queue depth", lambda r: r["queue"], max)
    add("Samples with a nonempty queue", lambda r: r["queue"] > 0, sum)
    lines.append("\nMinute snapshots can miss short spikes between samples.")
    return "\n\n".join(lines[:3]) + "\n\n" + "\n".join(lines[3:])
