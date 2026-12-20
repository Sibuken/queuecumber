"""PostgreSQL fault controls for the shared AC-801 tests."""

import os
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from queuecumber import Client
from tests.support.postgres import call, claim, connect, finish, session
from tests.support.queries import events, one, status

from .capabilities import Capabilities
from .catalog import app, echo


class Postgres:
    capabilities = Capabilities(
        "postgres",
        "PostgreSQL 15",
        "LISTEN/NOTIFY",
        True,
        (
            "Notifications are transient. Recovery reads durable commands.",
            "AsyncSession must use the same database as the journal.",
        ),
    )

    def __enter__(self):
        if os.getenv("QC_BACKEND_LAB") != "postgres":
            raise RuntimeError("Run make test-backends in a disposable project")
        self.db = connect()
        return self

    def __exit__(self, *exc):
        self.db.close()

    def start(self, workflow, key=None):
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

    def claim(self, pool="workflow"):
        return claim(self.db, session(self.db), pool)

    def finish(self, job, **out):
        return finish(self.db, job, **out)["status"]

    def renew(self, job):
        return call(self.db, "renew", session=job["session"], token=job["token"])

    def expire(self, job):
        result = self.db.execute(
            "update attempts set lease_until=clock_timestamp() where attempt_id=%s",
            (job["token"]["attempt_id"],),
        )
        assert result.rowcount == 1

    def tick(self):
        call(self.db, "tick")

    def fire_timer(self, run):
        result = self.db.execute(
            "update timers set due_at=clock_timestamp() where run_id=%s and state='ARMED'",
            (run,),
        )
        assert result.rowcount == 1
        self.tick()

    def events(self, run):
        return [event["event"] for event in events(self.db, run)]

    def status(self, run):
        return status(self.db, run)

    def ready(self, run):
        return one(
            self.db,
            "select count(*) from commands where run_id=%s and state='READY'",
            run,
        )

    def attempts(self, run):
        return one(self.db, "select count(*) from attempts where run_id=%s", run)

    def resolve(self, run, decision):
        return call(
            self.db,
            "resolve",
            run=run,
            step="s1",
            decision=decision,
            reason="provider receipt",
            revision=3,
            value="receipt",
            namespace="cloud",
            tenant="lab",
        )

    async def transactional_start(self, *, commit):
        dsn = os.environ["QUEUECUMBER_LISTEN_DSN"].replace(
            "postgresql:", "postgresql+psycopg:"
        )
        engine = create_async_engine(dsn)
        try:
            async with AsyncSession(engine) as tx:
                handle = await Client(app, "cloud", "lab", engine).start(
                    echo, "item", session=tx
                )
                assert self.ready(handle.run_id) == 0
                if commit:
                    await tx.commit()
                else:
                    await tx.rollback()
            return self.ready(handle.run_id) == 1
        finally:
            await engine.dispose()

    def wait(self, predicate):
        end = time.monotonic() + 15
        while time.monotonic() < end and self.process.poll() is None:
            if predicate():
                return
            time.sleep(0.03)
        raise AssertionError(self.log.read_text()[-1500:])

    @contextmanager
    def worker(self):
        node = str(uuid4())
        self.log = Path(f"/tmp/backend-{node}.log")
        with self.log.open("w") as log:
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
                    )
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

    def wait_completed(self, run):
        self.wait(lambda: self.status(run) == "SUCCEEDED")

    def notify_twice(self, run):
        # Separate commits prevent PostgreSQL coalescing identical notifications.
        for _ in range(2):
            before = self.log.read_text().splitlines().count("notified")
            self.db.execute("notify queuecumber_ready")
            self.wait(
                lambda: self.log.read_text().splitlines().count("notified") > before
            )
