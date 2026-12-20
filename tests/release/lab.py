# SPDX-FileCopyrightText: Queuecumber contributors

"""One disposable cluster, database, image and report directory per run."""

import json
import os
import secrets
import shutil
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString, Self, TypedDict, Unpack
from uuid import uuid4

import psycopg
import yaml

from queuecumber.backends.postgresql.sql import script
from tests.support.postgres import call as apply

if TYPE_CHECKING:
    from collections.abc import Callable

POSTGRES_IMAGE = (
    "postgres:15@sha256:"
    "dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd"
)


def wait[T](
    fn: Callable[[], T | None],
    seconds: float = 35,
    interval: float = 0.2,
) -> T:
    """Poll a condition until it succeeds or times out."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if result := fn():
            return result
        time.sleep(interval)
    raise TimeoutError(fn)


DEPLOYMENT = Path(__file__).resolve().parents[2] / "examples/deployment"


class _CommandOptions(TypedDict, total=False):
    check: bool
    data: str | None
    timeout: float


class Lab(ExitStack):
    """Manage an isolated deployment and its captured evidence."""

    compose_file = DEPLOYMENT / "compose/compose.yaml"

    def __init__(self, platform: str = "compose") -> None:
        """Create an isolated project, network name and report directory."""
        super().__init__()
        self.k8s = platform == "k8s"
        self.name = "qc" + uuid4().hex[:16]
        self.image = self.name + ":local"
        self.path = Path(os.environ.get("QC_LAB_DIR", f"reports/{self.name}"))
        self.path.mkdir(parents=True)
        self.network = "kind" if self.k8s else self.name
        self.env = os.environ | {
            "QUEUECUMBER_APP": "release",
            "QC_IMAGE": self.image,
            "QC_NETWORK": self.network,
            "QUEUECUMBER_POOLS": (
                '{"workflow":1,"async_io":2,"isolated":1,"blocking_io":1}'
            ),
        }
        print(self.path, platform, flush=True)

    def cmd(
        self,
        *args: str,
        check: bool = True,
        data: str | None = None,
        timeout: float = 240,
    ) -> str:
        """Run a command with bounded execution time."""
        r = subprocess.run(
            args,
            check=False,
            input=data,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )
        with (self.path / "commands.log").open("a") as out:
            print(*args, file=out)
            print(r.stdout, file=out)
        if check and r.returncode:
            print(r.stdout[-1500:])
            r.check_returncode()
        return r.stdout.strip()

    def kube(self, *args: str, **kw: Unpack[_CommandOptions]) -> str:
        """Run kubectl against the test cluster."""
        return self.cmd("kubectl", "--kubeconfig", self.config, *args, **kw)

    def __enter__(self) -> Self:
        """Acquire resources for this test environment."""
        try:
            self.setup()
        except BaseException:
            self.close()
            raise
        return self

    def postgres_mounts(self) -> tuple[str, ...]:
        """Describe the volumes used by the database container."""
        return ()

    def postgres_settings(self) -> tuple[str, ...]:
        """Return the PostgreSQL configuration for the exercise."""
        return ()

    def setup(self) -> None:
        """Prepare the isolated deployment."""
        self.cmd("git", "rev-parse", "HEAD")
        self.cmd(
            "docker",
            "build",
            "--target",
            "test",
            "-t",
            self.image,
            ".",
            timeout=600,
        )
        self.callback(self.cmd, "docker", "image", "rm", self.image, check=False)
        if self.k8s:
            self.config = str(self.path / "kubeconfig")
            kind = shutil.which("kind") or "reports/bin/kind-darwin-arm64"
            self.callback(Path(self.config).unlink, missing_ok=True)
            self.callback(
                self.cmd,
                kind,
                "delete",
                "cluster",
                "--name",
                self.name,
                "--kubeconfig",
                self.config,
                check=False,
            )
            self.cmd(
                kind,
                "create",
                "cluster",
                "--name",
                self.name,
                "--kubeconfig",
                self.config,
                "--image",
                "kindest/node:v1.34.0",
                "--wait",
                "100s",
            )
            self.cmd(kind, "load", "docker-image", self.image, "--name", self.name)
        else:
            self.cmd("docker", "network", "create", self.name)
            self.callback(self.cmd, "docker", "network", "rm", self.name, check=False)
        pwd = secrets.token_hex(18)
        self.env["POSTGRES_PASSWORD"] = pwd
        self.cmd(
            "docker",
            "run",
            "-d",
            "--rm",
            "--network",
            self.network,
            "--name",
            self.name,
            "-e",
            "POSTGRES_PASSWORD",
            "-p",
            "127.0.0.1::5432",
            *self.postgres_mounts(),
            POSTGRES_IMAGE,
            *self.postgres_settings(),
            "-c",
            "max_connections=250",
            "-c",
            "track_commit_timestamp=on",
            "-c",
            "track_functions=pl",
        )
        self.callback(self.cmd, "docker", "stop", "-t", "2", self.name, check=False)
        port = self.cmd("docker", "port", self.name, "5432").split(":")[-1]
        host = self.cmd(
            "docker",
            "inspect",
            "-f",
            "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
            self.name,
        )
        self.dsn = f"postgresql://postgres:{pwd}@127.0.0.1:{port}/postgres"
        self.env["QUEUECUMBER_LISTEN_DSN"] = (
            f"postgresql://postgres:{pwd}@{host}/postgres"
        )

        def ready() -> bool:
            try:
                self.db = self.enter_context(self.connection())
            except psycopg.OperationalError:
                return False
            return True

        wait(ready)
        self.runner = [
            "docker",
            "run",
            "--rm",
            "--network",
            self.network,
            "-e",
            "QUEUECUMBER_LISTEN_DSN",
            "-e",
            "QUEUECUMBER_APP",
            self.image,
        ]
        self.cmd(*self.runner, "queuecumber", "db", "migrate")
        self.db.execute(script("roles"))
        worker = secrets.token_hex(18)
        self.db.execute(
            f"create role runner login password '{worker}' in role qc_worker",
        )
        self.env["WORKER_DSN"] = f"postgresql://runner:{worker}@{host}/postgres"
        if self.k8s:
            self.kube(
                "create",
                "-f",
                "-",
                data=json.dumps(
                    {
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "metadata": {"name": "worker-db"},
                        "stringData": dict.fromkeys(
                            ["QUEUECUMBER_DSN", "QUEUECUMBER_LISTEN_DSN"],
                            self.env["WORKER_DSN"],
                        ),
                    },
                ),
            )
        self.callback(self.snapshot)

    def snapshot(self) -> None:
        """Capture the current deployment state."""
        for table in ("runs", "attempts", "activations", "history", "worker_sessions"):
            with (
                (self.path / (table + ".csv")).open("wb") as file,
                self.db.cursor().copy(f"copy {table} to stdout csv header") as copy,
            ):
                for block in copy:
                    file.write(block)

    def connection(self) -> psycopg.Connection:
        """Open a connection to the selected database."""
        return psycopg.connect(
            self.dsn,
            autocommit=True,
            connect_timeout=3,
            options="-c search_path=queuecumber,public -c statement_timeout=15000",
        )

    # The selected SQL column determines the type.
    def one(self, q: LiteralString, *params: object) -> Any:  # noqa: ANN401
        """Read one value from a query."""
        row = self.db.execute(q, params).fetchone()
        return row[0] if row else None

    def start(
        self,
        value: object,
        conn: psycopg.Connection | None = None,
        workflow: str = "cloud.release.v1",
    ) -> str:
        """Submit work to the test deployment."""
        return apply(
            conn or self.db,
            "start",
            namespace="cloud",
            tenant="test",
            workflow=workflow,
            run=str(uuid4()),
            key=str(uuid4()),
            input=value,
        )

    def compose(self, build: str, *args: str, **kw: Unpack[_CommandOptions]) -> str:
        """Run Compose in the selected project."""
        self.env["QC_BUILD"] = build
        return self.cmd(
            "docker",
            "compose",
            "-p",
            self.name + build,
            "-f",
            str(self.compose_file),
            *args,
            **kw,
        )

    def remove(self, build: str) -> None:
        """Remove a worker deployment."""
        if self.k8s:
            self.kube(
                "delete",
                "job",
                "worker-" + build,
                "--ignore-not-found",
                "--cascade=foreground",
            )
        else:
            self.compose(build, "down")

    def logs(self, build: str) -> str:
        """Read logs for the selected build."""
        if self.k8s:
            return self.kube("logs", "job/worker-" + build, check=False)
        return self.compose(build, "logs", "--tail", "300", check=False)

    def up(self, build: str, *, fail: bool = False, n: int = 1) -> None:
        """Start replicas of the requested build."""
        self.env["FAIL_WARM"] = "yes" if fail else "no"
        if self.k8s:
            job = yaml.safe_load((DEPLOYMENT / "kubernetes/worker.yaml").read_text())
            job["metadata"]["name"] = "worker-" + build
            c = job["spec"]["template"]["spec"]["containers"][0]
            c["image"] = self.image
            c["env"][1]["value"] = build
            c["env"].append({"name": "FAIL_WARM", "value": self.env["FAIL_WARM"]})
            self.kube("create", "-f", "-", data=json.dumps(job))
        else:
            self.callback(self.remove, build)
            self.compose(build, "up", "-d", "--scale", f"worker={n}")
        self.callback(self.logs, build)
        if fail:
            wait(lambda: "backoff pool=async_io" in self.logs(build), 45, 1)
        else:
            wait(
                lambda: (
                    self.one(
                        "select count(*) from worker_sessions where build=%s "
                        "and ready and mode='SERVING' and expires_at>now()",
                        build,
                    )
                    >= n
                ),
                60,
            )
        print(build, "failed warmup" if fail else "ready", flush=True)

    def cli(self, *args: str) -> str:
        """Run a management CLI command."""
        return self.cmd(
            *self.runner,
            "python",
            "tests/control/rollout.py",
            *args,
        ).splitlines()[-1]

    def activate(self, build: str, generation: int, *, reject: bool = False) -> None:
        """Activate a build using the observed generation."""
        try:
            result = self.cli(
                "deployment",
                "activate",
                "--group",
                "cloud",
                "--build",
                build,
                "--generation",
                str(generation),
                "--key",
                f"roll-{build}-{generation}",
            )
        except subprocess.CalledProcessError as e:
            if reject and "no ready compatible capacity" in e.stdout:
                return
            raise
        assert not reject, result
        assert int(result) == generation + 1, result
