# SPDX-FileCopyrightText: Queuecumber contributors

"""Run from the repository root with pytest and Docker Compose v2."""

# [START fixtures]
import subprocess
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from examples.hello.retry import app, retry
from queuecumber import Client

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator


@pytest.fixture(scope="module")
def journal_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """Provision an isolated PostgreSQL journal for the test session."""
    project = "qc-test-" + uuid4().hex
    compose = ["docker", "compose", "-p", project, "-f", "examples/compose.yaml"]
    log = tmp_path_factory.mktemp("journal") / "compose.log"
    print(f"Compose log: {log}")
    try:
        subprocess.run([*compose, "build", "worker"], check=True, timeout=1200)
        subprocess.run(
            [*compose, "up", "-d", "--wait", "--wait-timeout", "120", "worker"],
            check=True,
            timeout=150,
        )
        address = subprocess.check_output(
            [*compose, "port", "journal", "5432"],
            text=True,
            timeout=15,
        ).strip()
        yield f"postgresql+psycopg://qc:local-demo@{address}/qc"
    finally:
        try:
            with log.open("w") as output:
                subprocess.run(
                    [*compose, "logs", "--no-color"],
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    timeout=30,
                    check=False,
                )
        finally:
            subprocess.run([*compose, "down", "-v"], check=True, timeout=120)
            subprocess.run(["docker", "image", "rm", project + "-worker"], check=False)


@pytest_asyncio.fixture
async def engine(journal_url: str) -> AsyncIterator[AsyncEngine]:
    """Dispose of the async database pool after each test."""
    pool = create_async_engine(journal_url)
    try:
        yield pool
    finally:
        await pool.dispose()


# [END fixtures]


# [START rollback]
@pytest.mark.asyncio
async def test_rollback_hides_start(engine: AsyncEngine) -> None:
    client = Client(app, "cloud", "shop", engine)
    count = text("SELECT count(*) FROM queuecumber.runs WHERE run_id = :id")
    async with AsyncSession(engine) as session, engine.connect() as observer:
        handle = await client.start(retry, "BOX-18", session=session)
        params = {"id": handle.run_id}
        assert await session.scalar(count, params) == 1
        assert await observer.scalar(count, params) == 0
        await session.rollback()
        assert await observer.scalar(count, params) == 0


# [END rollback]


# [START retry]
@pytest.mark.asyncio
async def test_duplicate_start_and_retry(engine: AsyncEngine) -> None:
    client = Client(app, "cloud", "shop", engine)
    key = uuid4().hex
    async with AsyncSession(engine) as session, session.begin():
        first = await client.start(
            retry,
            "BOX-17",
            idempotency_key=key,
            session=session,
        )

    second = await client.start(retry, "BOX-17", idempotency_key=key)
    assert second.run_id == first.run_id
    assert await second.result(timeout=30) == "BOX-17 found on attempt 2"

    history = text(
        "SELECT data->>'event' FROM queuecumber.history WHERE run_id = :id "
        "ORDER BY seq",
    )
    async with engine.connect() as conn:
        events = (await conn.scalars(history, {"id": first.run_id})).all()
    assert events.count("WorkflowStarted") == 1
    assert events.count("RetryScheduled") == 1
    assert events.count("ActivitySucceeded") == 1
    assert events[-1] == "WorkflowSucceeded"


# [END retry]
