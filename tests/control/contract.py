# SPDX-FileCopyrightText: Queuecumber contributors

"""Load the management API contract for control tests."""

from pathlib import Path

import yaml

api = yaml.safe_load(Path("contracts/openapi.yaml").read_text())
operations = {
    op["operationId"]: (p, m, op)
    for p, path in api["paths"].items()
    for m, op in path.items()
    if m in ("get", "post", "delete") and p.startswith("/api/")
}
