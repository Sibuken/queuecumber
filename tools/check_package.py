# SPDX-FileCopyrightText: Queuecumber contributors

"""Build a native wheel and test offline installs outside the checkout."""

import argparse
import json
import os
import platform
import re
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


def validate_wheel(wheel: Path, version: str, target: str) -> None:
    """Check that the wheel contains the CLI, SDK and types for one platform."""
    if target.startswith("macosx_"):
        arch = re.escape(target.removeprefix("macosx_"))
        tag = rf"macosx_\d+_\d+_{arch}"
    elif target.startswith("manylinux_2_28_"):
        tag = re.escape(target)
    else:
        msg = f"Unsupported wheel platform: {target}"
        raise ValueError(msg)
    if not re.fullmatch(
        rf"queuecumber-{re.escape(version)}-py3-none-{tag}\.whl",
        wheel.name,
    ):
        msg = f"Unexpected wheel for {target}: {wheel.name}"
        raise ValueError(msg)
    with ZipFile(wheel) as package:
        info = f"queuecumber-{version}.dist-info"
        package.getinfo(f"{info}/licenses/LICENSE")
        script = package.getinfo(f"queuecumber-{version}.data/scripts/queuecumber")
        if not script.external_attr >> 16 & 0o111:
            msg = "The packaged worker is not executable"
            raise ValueError(msg)
        for name in (
            "__init__.py",
            "py.typed",
            "_runtime/executor_pb2.pyi",
            "outbox.py",
            "operation_reads.py",
            "_schema.py",
            "expressions.py",
            "subscriptions.py",
            "_subscriptions.py",
        ):
            package.getinfo("queuecumber/" + name)
        if any(
            name.endswith(".sql") or "/migrations/" in name
            for name in package.namelist()
        ):
            msg = "Database migrations must ship in the Rust binary"
            raise ValueError(msg)


def build_wheel(root: Path, output: Path, env: dict[str, str]) -> Path:
    """Build the release binary with the project's locked Cargo dependencies."""
    config = tomllib.loads((root / "pyproject.toml").read_text())
    (maturin,) = config["build-system"]["requires"]
    command = ["uvx", "--python", sys.executable, "--from", maturin]
    options = []
    if sys.platform == "linux":
        command.extend(["--with", "ziglang~=0.15.2"])
        options.extend(["--zig", "--compatibility", "manylinux_2_28"])
    subprocess.run(
        [
            *command,
            "maturin",
            "build",
            "--release",
            "--locked",
            *options,
            "--out",
            output,
        ],
        check=True,
        env=env,
        cwd=root,
    )
    (wheel,) = output.glob("*.whl")
    return wheel


def check_cli(root: Path, tmp: Path, version: str, env: dict[str, str]) -> None:
    """Verify the installed worker runs its matching SDK in a fresh directory."""
    cli = tmp / "venv/bin/queuecumber"
    reported = subprocess.check_output(
        [cli, "--version"],
        env=env,
        cwd=tmp,
        text=True,
    )
    if reported.strip() != f"queuecumber {version}":
        msg = f"Worker version mismatch: {reported}"
        raise ValueError(msg)
    shutil.copyfile(root / "examples/hello/basic.py", tmp / "basic.py")
    catalog = subprocess.check_output(
        [cli, "catalog", "export"],
        env={**env, "QUEUECUMBER_APP": "basic:app"},
        cwd=tmp,
    )
    if "demo.label.v1" not in json.loads(catalog)["handlers"]:
        msg = "The installed CLI could not load the application"
        raise ValueError(msg)


def check_subscriptions(root: Path, tmp: Path, env: dict[str, str]) -> None:
    """Compare a real exported plan and offline delivery with the installed wheel."""
    cli = tmp / "venv/bin/queuecumber"
    fixtures = root / "crates/queuecumber/tests/fixtures"
    shutil.copyfile(
        root / "tests/subscriptions/fixtures/resources.py",
        tmp / "resources.py",
    )
    catalog = subprocess.check_output(
        [cli, "catalog", "export"],
        env={**env, "QUEUECUMBER_APP": "resources:app"},
        cwd=tmp,
    )
    (plan,) = json.loads(catalog)["subscriptions"]
    (tmp / "plan.json").write_text(json.dumps(plan))
    sample = json.loads((fixtures / "deliveries.json").read_bytes())[0]
    (tmp / "delivery.json").write_text(json.dumps(sample["input"]))
    result = subprocess.check_output(
        [
            cli,
            "subscriptions",
            "test",
            "--plan",
            "plan.json",
            "--input",
            "delivery.json",
        ],
        env=env,
        cwd=tmp,
    )
    # Exercise SDK discovery without relying on the shell's choice of worker.
    projected = subprocess.check_output(
        [
            tmp / "venv/bin/python",
            "-c",
            (
                "import json, resources; "
                "event = json.load(open('delivery.json')); "
                "summary = resources.events.explain(**event); "
                "assert summary['outcome'] == 'signal' and 'payload' not in summary; "
                "print(json.dumps(resources.events.test(**event)))"
            ),
        ],
        env={**env, "PATH": ""},
        cwd=tmp,
    )
    if (
        json.loads(projected) != sample["expect"]
        or json.loads(result) != sample["expect"]
    ):
        msg = "The installed worker projected a different signal"
        raise ValueError(msg)


def prepare_lab(root: Path, tmp: Path, binary: Path) -> None:
    """Expose just Docker and the example files in the clean environment."""
    docker = shutil.which("docker")
    if docker is None:
        msg = "The two-broker example requires Docker Compose"
        raise FileNotFoundError(msg)
    (binary / "docker").symlink_to(docker)
    shutil.copytree(
        root / "examples/managed_subscriptions",
        tmp / "examples/managed_subscriptions",
        ignore=shutil.ignore_patterns("__pycache__"),
    )


def options() -> argparse.Namespace:
    """Parse platform, artifact and verification options."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--release-tag")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--dist-dir", type=Path)
    source.add_argument("--wheel", type=Path, help="Verify an existing platform wheel")
    parser.add_argument("--wheelhouse", type=Path)
    parser.add_argument("--platform")
    parser.add_argument("--subscription-lab", action="store_true")
    return parser.parse_args()


def main() -> None:
    """Check both minimal and PostgreSQL installs with no compiler on PATH."""
    args = options()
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
        wheels = tmp / "wheelhouse"
        wheels.mkdir()
        target = "macosx" if sys.platform == "darwin" else "manylinux_2_28"
        if args.wheel:
            wheel = wheels / args.wheel.name
            shutil.copyfile(args.wheel, wheel)
        else:
            wheel = build_wheel(root, wheels, env)
        validate_wheel(
            wheel,
            version,
            args.platform or f"{target}_{platform.machine()}",
        )

        def run(*cmd: str | Path) -> None:
            subprocess.run(cmd, check=True, env=env, cwd=tmp)

        run(sys.executable, "-I", "-m", "venv", tmp / "venv")
        binary = tmp / "venv/bin"
        python = binary / "python"
        pip = (python, "-I", "-m", "pip", "--disable-pip-version-check")
        run(
            *pip,
            "download",
            "--only-binary=:all:",
            "--require-hashes",
            "--dest",
            wheels,
            "-r",
            root / "requirements-runtime.lock",
        )
        env["PATH"] = str(binary)

        def install(requirement: str) -> None:
            run(
                *pip,
                "install",
                "--no-index",
                "--no-cache-dir",
                "--only-binary=:all:",
                "--find-links",
                wheels,
                requirement,
            )
            run(*pip, "check")

        install(f"queuecumber=={version}")
        check_cli(root, tmp, version, env)
        check_subscriptions(root, tmp, env)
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
for method in (
    'find_runs_by_key', 'get_run_details', 'get_run_keys', 'list_workflow_runs',
):
    assert callable(getattr(Client, method))
assert not any(k.startswith('queuecumber._runtime') for k in sys.modules)
for old in ('backends', 'storage', 'cli', 'watcher', 'operations', 'management'):
    assert find_spec('queuecumber.' + old) is None
assert 'google.protobuf' not in sys.modules and 'pydantic' not in sys.modules
assert all(
    find_spec(name) is None
    for name in (
        'alembic', 'psycopg', 'sqlalchemy',
        'pydantic', 'pydantic_settings', 'google',
    )
)
""",
        )
        run(python, "-I", root / "examples/hello/basic.py")
        install(f"queuecumber[postgres]=={version}")
        run(
            python,
            "-I",
            "-c",
            """from importlib.util import find_spec
from queuecumber import App, Client
from queuecumber.backend import RunKey
from queuecumber.outbox import Outbox, OutboxStart
from queuecumber.postgres import Postgres
from inspect import signature
from typing import get_type_hints
from sqlalchemy.ext.asyncio import AsyncSession
import sys
for method in (Outbox.enqueue, Outbox.get):
    assert signature(method).parameters["session"].annotation is AsyncSession
    assert get_type_hints(method)["session"] is AsyncSession
assert "workflow_id" in signature(Outbox.enqueue).parameters
assert signature(Postgres.result).parameters["key"].annotation is RunKey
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
        if args.subscription_lab:
            prepare_lab(root, tmp, binary)
            run(python, "-m", "examples.managed_subscriptions")
        if args.dist_dir:
            args.dist_dir.mkdir(parents=True)
            shutil.copyfile(wheel, args.dist_dir / wheel.name)
        if args.wheelhouse:
            shutil.copytree(wheels, args.wheelhouse)


if __name__ == "__main__":
    main()
