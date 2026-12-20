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
                "executor_pb2.pyi",
                "contracts/openapi.yaml",
            ]:
                package.getinfo("queuecumber/" + name)
            expected = {
                p.relative_to(root / "python").as_posix(): p.read_bytes()
                for p in (root / "python/queuecumber/backends/postgresql/sql").rglob(
                    "*.sql",
                )
            }
            actual = {
                name: package.read(name)
                for name in package.namelist()
                if name.endswith(".sql")
            }
            if actual != expected:
                msg = "Packaged SQL differs from the source tree"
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
from queuecumber import App, Client, WorkflowContext, activate
from queuecumber.backends import Backend, RunKey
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
            """from queuecumber import App,Client,WorkflowContext
from queuecumber import executor,management,operations,storage
from queuecumber.registry import load_app
from queuecumber.backends.postgresql.sql import script
app=App('cloud')
assert load_app('__main__:app') is app
from alembic.script import ScriptDirectory
from queuecumber.backends.postgresql.migrations import configuration
from queuecumber.backends.postgresql.migrations.outbox import render
from queuecumber.outbox import OutboxStart
assert OutboxStart.__tablename__ == 'qc_starts'
assert 'qc_starts' in render()
assert ScriptDirectory.from_config(configuration()).get_base() == '0001_journal'
assert 'qc_worker' in script('roles')
assert management.API['openapi'].startswith('3.')
""",
        )
        if args.dist_dir:
            args.dist_dir.mkdir(parents=True)
            for artifact in (wheel, sdist):
                shutil.copyfile(artifact, args.dist_dir / artifact.name)


if __name__ == "__main__":
    main()
