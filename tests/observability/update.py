# SPDX-FileCopyrightText: Queuecumber contributors

"""Host-side fixture. Install a distinct compatible release during a browser session."""

import hashlib
import os
import re
import subprocess
import sys
from pathlib import Path

from tools.publish_ui import install

project = os.environ["QC_PROJECT"]
if not re.fullmatch("qc[a-f0-9]{32}", project):
    msg = "isolated project required"
    raise ValueError(msg)
root = Path("reports") / project / "panel"
command = [
    "docker",
    "compose",
    "-p",
    project,
    "-f",
    "compose.yaml",
    "-f",
    "tests/observability/stack.yaml",
    "exec",
    "-T",
    "test",
    "python",
    "tests/observability/browser.py",
]
if len(sys.argv) > 1:
    if sys.argv[1] not in ("gap", "reconnect"):
        msg = "Expected gap or reconnect"
        raise SystemExit(msg)
    subprocess.run([*command, *sys.argv[1:]], check=True)
    sys.exit(0)
before = subprocess.check_output([*command, "identity"])
subprocess.run(
    ["npm", "--prefix", "ui", "run", "build"],
    check=True,
    env=os.environ | {"VITE_UI_REVISION": os.urandom(8).hex()},
    capture_output=True,
)
source = Path("ui/dist")
install(source, root, hashlib.sha256((source / "bundle.json").read_bytes()).hexdigest())
subprocess.run([*command, "revoke"], check=True)
assert before == subprocess.check_output([*command, "identity"])
