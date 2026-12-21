# SPDX-FileCopyrightText: Queuecumber contributors

"""Install the wheel from the sdist and verify the API outside the checkout."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from zipfile import ZipFile


def validate_tag(tag: str, version: str) -> None:
    """Require the release tag to match the package version."""
    if tag != f"v{version}":
        msg = f"Expected release tag v{version}"
        raise ValueError(msg)


def main() -> None:
    """Build the distributions and verify both minimal and PostgreSQL installs."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--release-tag")
    parser.add_argument("--dist-dir", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    version = project["version"]
    if args.release_tag is not None:
        validate_tag(args.release_tag, version)
    env = os.environ.copy()
    for key in ("VIRTUAL_ENV", "PYTHONPATH"):
        env.pop(key, None)
    with tempfile.TemporaryDirectory() as work:
        tmp = Path(work)

        def run(*cmd: str | Path) -> None:
            subprocess.run(cmd, check=True, env=env, cwd=tmp)

        run("uv", "build", root, "--python", sys.executable, "--out-dir", tmp)
        (wheel,) = tmp.glob("*.whl")
        (sdist,) = tmp.glob("*.tar.gz")
        if (
            sdist.name != f"queuecumber-{version}.tar.gz"
            or wheel.name != f"queuecumber-{version}-py3-none-any.whl"
        ):
            msg = "Unexpected distribution name or version"
            raise ValueError(msg)
        with ZipFile(wheel) as package:
            package.getinfo(f"queuecumber-{version}.dist-info/licenses/LICENSE")
            for name in [
                "py.typed",
                "_runtime/executor_pb2.pyi",
                "outbox.py",
            ]:
                package.getinfo("queuecumber/" + name)
            if any(
                name.endswith(".sql") or "/migrations/" in name
                for name in package.namelist()
            ):
                msg = "Database migrations must ship in the Rust binary"
                raise ValueError(msg)
        run("uv", "venv", "--python", sys.executable, tmp / "venv")
        python = tmp / "venv/bin/python"

        def install(requirement: str | Path) -> None:
            run(
                "uv",
                "pip",
                "install",
                "--python",
                python,
                "--constraint",
                root / "requirements-runtime.lock",
                requirement,
            )

        install(wheel)
        run("uv", "pip", "check", "--python", python)
        run(
            python,
            "-I",
            "-c",
            """from importlib.util import find_spec
from queuecumber import App, Backend, Client, RunKey, WorkflowContext, activate
import sys
from unittest.mock import create_autospec
backend = create_autospec(Backend, instance=True)
assert Client(App("cloud"), "cloud", "shop", backend=backend).backend is backend
assert not any(k.startswith('queuecumber._runtime') for k in sys.modules)
for old in ('backends', 'storage', 'cli', 'watcher', 'operations', 'management'):
    assert find_spec('queuecumber.' + old) is None
assert 'google.protobuf' not in sys.modules
assert all(find_spec(name) is None for name in ('alembic', 'psycopg', 'sqlalchemy'))
""",
        )
        run(python, "-I", root / "examples/hello/basic.py")
        install(f"{wheel}[postgres]")
        run("uv", "pip", "check", "--python", python)
        run(
            python,
            "-I",
            "-c",
            """from importlib.util import find_spec
from queuecumber import App, Client
from queuecumber.outbox import Outbox, OutboxStart
import sys
assert find_spec('alembic') is None and 'google.protobuf' not in sys.modules
assert OutboxStart.__tablename__ == "qc_starts"
assert Outbox(App('cloud'), 'cloud', 'shop').tenant == "shop"
""",
        )
        run(
            python,
            "-I",
            "-c",
            """from queuecumber import App
from queuecumber._runtime import catalog, executor, manual
from queuecumber._runtime.registry import load_app
app=App('cloud')
assert load_app('__main__:app') is app
assert catalog.schema(int) == {'type': 'integer'}
assert callable(manual.start)
""",
        )
        if args.dist_dir:
            args.dist_dir.mkdir(parents=True)
            for artifact in (wheel, sdist):
                shutil.copyfile(artifact, args.dist_dir / artifact.name)


if __name__ == "__main__":
    main()
