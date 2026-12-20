# SPDX-FileCopyrightText: Queuecumber contributors

"""Validate the public protocol inputs and recovery fixture without a running stack."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(path: str) -> str:
    """Load a named contract from the source tree."""
    return (ROOT / path).read_text(encoding="utf-8")


def require(ok: object, message: str) -> None:
    """Reject a contract violation with a diagnostic."""
    if not ok:
        raise ValueError(message)


SNAPSHOT_DELAY_MS = 5000
EXPECTED_STATUS_CALLS = 2


def check_snapshot() -> None:
    """Validate the recorded snapshot workflow history."""
    fixture = json.loads(read("tests/recovery/snapshot.json"))
    events = fixture["expected_projection"]
    require(fixture["scenario"] == "AC-111", "Incorrect ID for recovery test")
    require(
        [e["event"] for e in events]
        == [
            "WorkflowStarted",
            "CommandRecorded",
            "ActivitySucceeded",
            "CommandRecorded",
            "ActivitySucceeded",
            "CommandRecorded",
            "TimerFired",
            "CommandRecorded",
            "ActivitySucceeded",
            "WorkflowSucceeded",
        ],
        "Reference events changed order",
    )
    require(
        [e["step_id"] for e in events[1:-1]]
        == ["s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4"],
        "Step identity mismatch",
    )
    totals = fixture["expected"]
    require(
        events[5]["duration_ms"] == SNAPSHOT_DELAY_MS
        and events[4]["value"] == "creating"
        and events[8]["value"] == "available",
        "Check the timer and simulator responses",
    )
    require(
        events[2]["value"]
        == events[3]["input"]
        == events[7]["input"]
        == events[-1]["value"]
        == totals["result"],
        "Changed ID of snapshot",
    )
    require(
        totals["create_calls"] == totals["resources_created"] == 1
        and totals["status_calls"] == EXPECTED_STATUS_CALLS
        and totals["accepted_terminal_events"] == 1
        and totals["open_commands"] == totals["live_leases"] == 0,
        "Incorrect final counters for AC-111",
    )


if __name__ == "__main__":
    require(
        'syntax = "proto3";' in read("contracts/executor.proto"),
        "Expected the proto3 executor contract",
    )
    require(
        read("contracts/openapi.yaml").startswith("openapi: 3.1."),
        "Expected an OpenAPI 3.1 contract",
    )
    check_snapshot()
    print("Protocol inputs and AC-111 reference history checked.")
