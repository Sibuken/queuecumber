"""Install a wheel built from the sdist and smoke-test the public API outside the checkout."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from zipfile import ZipFile


def main():
    root = Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    for key in ("VIRTUAL_ENV", "PYTHONPATH"):
        env.pop(key, None)
    with tempfile.TemporaryDirectory() as work:
        tmp = Path(work)

        def run(*cmd):
            subprocess.run(cmd, check=True, env=env, cwd=tmp)

        run("uv", "build", root, "--python", sys.executable, "--out-dir", tmp)
        (wheel,) = tmp.glob("*.whl")
        with ZipFile(wheel) as package:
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


if __name__ == "__main__":
    main()
