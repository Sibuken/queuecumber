# SPDX-FileCopyrightText: Queuecumber contributors

"""Check management operations against the OpenAPI contract."""

import pytest
from jsonschema import Draft202012Validator

from tests.control.contract import api, operations


@pytest.mark.parametrize(
    "operation",
    [
        "login",
        "sessionStatus",
        "logout",
        "listClusters",
        "watchClusters",
        "getInput",
        "getResult",
        "rerun",
        "listReviews",
        "listWorkers",
        "getDeployment",
        "listQueues",
        "getAttention",
        "getCapacity",
        "previewSchedule",
        "listLimits",
        "listSchedules",
        "getSchedule",
        "applySchedule",
        "pauseSchedule",
        "resumeSchedule",
        "listNotifications",
    ],
)
def test_ac502_contract(operation: str) -> None:
    _, _, op = operations[operation]
    assert op["x-permission"]
    assert "default" in op["responses"]
    if body := op.get("requestBody"):
        item = body["content"]["application/json"]
        validator = Draft202012Validator(
            {"components": api["components"], **item["schema"]},
        )
        validator.validate(item["example"])
        assert not validator.is_valid(item["example"] | {"extra": 1})
