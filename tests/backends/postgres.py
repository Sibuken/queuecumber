# SPDX-FileCopyrightText: Queuecumber contributors

"""PostgreSQL fault controls for the shared AC-801 tests."""

import os
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Self
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from queuecumber import Client
from tests.subscriptions.lab import SCOPE, add, register, send
from tests.subscriptions.lab import worker as reader_command
from tests.support.postgres import call, claim, connect, finish, session
from tests.support.queries import events, one, status

from .capabilities import Capabilities
from .catalog import app, echo
from .catalog import events as subscription

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


class Postgres:
    """Drive the PostgreSQL profile through the backend contract."""

    capabilities = Capabilities(
        "postgres",
        "PostgreSQL 15",
        "LISTEN/NOTIFY",
        shared_sql_session=True,
        subscription_starts=True,
        limits=(
            "Notifications are transient. Recovery reads durable commands.",
            "AsyncSession must use the same database as the journal.",
        ),
    )

    def __enter__(self) -> Self:
        """Acquire resources for this test environment."""
        if os.getenv("QC_BACKEND_LAB") != "postgres":
            msg = "Run make test-backends in a disposable project"
            raise RuntimeError(msg)
        self.db = connect()
        return self

    def __exit__(self, *exc: object) -> None:
        """Release the test environment after execution."""
        self.db.close()

    def start(self, workflow: str, key: str | None = None) -> str:
        """Submit work to the test deployment."""
        return call(
            self.db,
            "start",
            run=str(uuid4()),
            workflow=workflow,
            key=key or str(uuid4()),
            namespace="cloud",
            tenant="lab",
            input="item",
        )

    def claim(self, pool: str = "workflow") -> dict:
        """Claim the next eligible command."""
        return claim(self.db, session(self.db), pool)

    def finish(self, job: dict, **out: object) -> str:
        """Complete the claimed attempt."""
        return finish(self.db, job, **out)["status"]

    def renew(self, job: dict) -> bool:
        """Extend the current lease."""
        return call(self.db, "renew", session=job["session"], token=job["token"])

    def expire(self, job: dict) -> None:
        """Force a lease past its deadline."""
        result = self.db.execute(
            "update attempts set lease_until=clock_timestamp() where attempt_id=%s",
            (job["token"]["attempt_id"],),
        )
        assert result.rowcount == 1

    def tick(self) -> None:
        """Advance the scheduler once."""
        call(self.db, "tick")

    def fire_timer(self, run: str) -> None:
        """Make the recorded timer eligible."""
        result = self.db.execute(
            "update timers set due_at=clock_timestamp() where run_id=%s and "
            "state='ARMED'",
            (run,),
        )
        assert result.rowcount == 1
        self.tick()

    def events(self, run: str) -> list:
        """Read the ordered workflow history."""
        return [event["event"] for event in events(self.db, run)]

    def status(self, run: str) -> str:
        """Read the status of a run."""
        return status(self.db, run)

    def ready(self, run: str) -> int:
        """Count eligible commands."""
        return one(
            self.db,
            "select count(*) from commands where run_id=%s and state='READY'",
            run,
        )

    def attempts(self, run: str) -> int:
        """Count attempts for a run."""
        return one(self.db, "select count(*) from attempts where run_id=%s", run)

    def resolve(self, run: str, decision: object) -> object:
        """Record a decision on the uncertain operation."""
        return call(
            self.db,
            "resolve",
            run=run,
            step="s1",
            decision=decision,
            revision=3,
            value="receipt",
            namespace="cloud",
            tenant="lab",
        )

    async def transactional_start(self, *, commit: bool) -> bool:
        """Exercise submission in a caller-owned transaction."""
        dsn = os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql:",
            "postgresql+psycopg:",
        )
        engine = create_async_engine(dsn)
        try:
            async with AsyncSession(engine) as tx:
                handle = await Client(app, "cloud", "lab", engine).start(
                    echo,
                    "item",
                    session=tx,
                )
                assert self.ready(handle.run_id) == 0
                if commit:
                    await tx.commit()
                else:
                    await tx.rollback()
            return self.ready(handle.run_id) == 1
        finally:
            await engine.dispose()

    def wait(self, predicate: Callable) -> None:
        """Poll a condition until it succeeds or times out."""
        end = time.monotonic() + 15
        while time.monotonic() < end and self.process.poll() is None:
            if predicate():
                return
            time.sleep(0.03)
        raise AssertionError(self.log.read_text()[-1500:])

    @contextmanager
    def worker(self) -> Iterator:
        """Run a worker for the scope of the test."""
        node = str(uuid4())
        with NamedTemporaryFile(
            mode="w",
            prefix=f"backend-{node}-",
            suffix=".log",
        ) as log:
            self.log = Path(log.name)
            self.process = subprocess.Popen(
                ["queuecumber", "worker", "start"],
                env=os.environ | {"NODE": node},
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            try:
                self.wait(
                    lambda: (
                        "subscribed" in self.log.read_text()
                        and one(
                            self.db,
                            "select exists(select from worker_sessions where node=%s)",
                            node,
                        )
                    ),
                )
                yield
            finally:
                self.process.terminate()
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait()
                    raise

    def wait_completed(self, run: str) -> None:
        """Wait for the run to reach a terminal state."""
        self.wait(lambda: self.status(run) == "SUCCEEDED")

    def notify_twice(self, _run: str) -> None:
        # Separate commits prevent PostgreSQL coalescing identical notifications.
        """Send duplicate wake-up notifications."""
        for _ in range(2):
            before = self.log.read_text().splitlines().count("notified")
            self.db.execute("notify queuecumber_ready")
            self.wait(
                lambda before=before: (
                    self.log.read_text().splitlines().count("notified") > before
                ),
            )

    def acquire_reader(self, source: str) -> dict:
        """Use the native management and ownership functions on the test database."""
        plan = subscription.export()
        assert "error" not in add(self.db, plan, source)
        scope = SCOPE | {"id": source, "targets": ["echo"], "start_targets": ["echo"]}
        sid = register(self.db, plan, scopes=[scope])
        lease = reader_command(self.db, "claim", sid)[0]["token"]
        assert reader_command(self.db, "status", sid, token=lease, state="RUNNING")
        return lease

    def release_reader(self, lease: dict) -> None:
        """Relinquish the current assignment."""
        assert reader_command(self.db, "release", lease["session"], token=lease)

    def deliver(self, lease: dict, event: dict) -> dict | int | str:
        """Use the same fenced entry point as the AMQP consumer."""
        return send(self.db, lease, event)
