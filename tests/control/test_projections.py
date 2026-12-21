# SPDX-FileCopyrightText: Queuecumber contributors

"""Validate that exported SDK metadata contains no Python callables."""

import json

from queuecumber._runtime.catalog import export


def test_catalog_export() -> None:
    catalog = json.loads(json.dumps(export()))["handlers"]
    workflow = catalog["cloud.prepare_snapshot.v1"]
    assert workflow["manual"]
    assert workflow["input"]["required"] == ["volume_id"]
    assert workflow["kind"] == "workflow"
    assert catalog["cloud.approval.v1"]["signals"]["builtins.str"] == {"type": "string"}
