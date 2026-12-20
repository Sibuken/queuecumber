"""Install a wheel built from the sdist and smoke-test the public API outside the checkout."""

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
    if tag != f"v{version}":
        raise ValueError(f"Expected release tag v{version}")


def main():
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

        def run(*cmd):
            subprocess.run(cmd, check=True, env=env, cwd=tmp)

        run("uv", "build", root, "--python", sys.executable, "--out-dir", tmp)
        (wheel,) = tmp.glob("*.whl")
        (sdist,) = tmp.glob("*.tar.gz")
        if (
            sdist.name != f"queuecumber-{version}.tar.gz"
            or wheel.name != f"queuecumber-{version}-py3-none-any.whl"
        ):
            raise ValueError("Unexpected distribution name or version")
        with ZipFile(wheel) as package:
            package.getinfo(f"queuecumber-{version}.dist-info/licenses/LICENSE")
            for name in [
                "py.typed",
                "executor_pb2.pyi",
                "contracts/openapi.yaml",
                "deploy/application.sql",
                *("migrations/" + p.name for p in (root / "migrations").glob("*.sql")),
            ]:
                package.getinfo("queuecumber/" + name)
        run("uv", "venv", "--python", sys.executable, tmp / "venv")
        python = tmp / "venv/bin/python"
        run("uv", "pip", "install", "--python", python, "--no-deps", wheel)
        run(
            "uv",
            "pip",
            "install",
            "--python",
            python,
            "--require-hashes",
            "-r",
            root / "deploy/runtime.lock",
        )
        run("uv", "pip", "check", "--python", python)
        run(
            python,
            "-I",
            "-c",
            """from queuecumber import App,Client,WorkflowContext,executor,management,operations,storage
from queuecumber.registry import load_app
from queuecumber.resources import resource
app=App('cloud')
assert load_app('__main__:app') is app
assert 'qc_starts' in resource('deploy','application.sql')
assert 'create schema' in resource('migrations','001.sql')
assert management.API['openapi'].startswith('3.')
""",
        )
        if args.dist_dir:
            args.dist_dir.mkdir(parents=True)
            for artifact in (wheel, sdist):
                shutil.copyfile(artifact, args.dist_dir / artifact.name)


if __name__ == "__main__":
    main()
