# SPDX-FileCopyrightText: Queuecumber contributors

"""Generate pip inputs from uv.lock. CI only compares them."""

import argparse
import subprocess
from pathlib import Path


def main() -> None:
    """Export pinned requirements from uv.lock or check for drift."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    for path, extra in [
        (Path("requirements.lock"), []),
        (Path("requirements-runtime.lock"), ["--no-dev"]),
    ]:
        data = subprocess.check_output(
            [
                "uv",
                "export",
                "--locked",
                "--extra",
                "postgres",
                "--no-emit-project",
                "--no-header",
                "--no-annotate",
                *extra,
            ],
        )
        data = b"# Generated from uv.lock by make locks.\n" + data
        if args.check:
            if not path.exists() or path.read_bytes() != data:
                msg = f"stale {path}, run make locks"
                raise SystemExit(msg)
        else:
            path.write_bytes(data)


if __name__ == "__main__":
    main()
