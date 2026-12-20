# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-801. Assertions shared by each storage and transport profile."""

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from tests.backends.profiles import FACTORIES

if TYPE_CHECKING:
    from collections.abc import Iterator

    from tests.backends.postgres import Postgres


@pytest.fixture(params=FACTORIES, ids=lambda factory: factory.capabilities.name)
def backend(request: pytest.FixtureRequest) -> Iterator[Postgres]:
    """Provide a fresh instance of the selected backend profile."""
    with request.param() as profile:
        yield profile


def test_ac801_restart_and_duplicate_notifications(backend: Postgres) -> None:
    with backend.worker():
        pass
    # A timer continuation becomes runnable while the consumer is offline.
    run = backend.start("pause")
    job = backend.claim()
    assert (
        backend.finish(
            job,
            command={"kind": "sleep", "duration_ms": 60000, "step_id": "s1"},
        )
        == "COMMITTED"
    )
    backend.tick()
    assert not backend.claim()
    backend.fire_timer(run)
    backend.tick()
    assert backend.ready(run) == 1
    with backend.worker():
        backend.wait_completed(run)
        before = backend.events(run)
        backend.notify_twice(run)
    assert (
        backend.events(run)
        == before
        == ["WorkflowStarted", "CommandRecorded", "TimerFired", "WorkflowSucceeded"]
    )
    assert backend.ready(run) == 0
    assert backend.attempts(run) == 2


def test_ac801_lease_and_replay(backend: Postgres) -> None:
    key = str(uuid4())
    run = backend.start("echo", key=key)
    assert backend.start("echo", key=key) == run
    first = backend.claim()
    assert backend.renew(first)
    backend.expire(first)
    assert not backend.renew(first)
    backend.tick()
    second = backend.claim()
    assert second["token"]["epoch"] > first["token"]["epoch"]
    assert backend.finish(first, success="late") == "STALE"
    assert backend.finish(second, success="ok") == "COMMITTED"
    assert backend.finish(second, success="ok") == "DUPLICATE"
    assert backend.finish(second, success="different") == "CONFLICT"
    assert backend.events(run) == ["WorkflowStarted", "WorkflowSucceeded"]


def test_ac801_review_and_causal_order(backend: Postgres) -> None:
    run = backend.start("review")
    job = backend.claim()
    step = {"handler": "external", "input": "item", "step_id": "s1"}
    assert backend.finish(job, command=step) == "COMMITTED"
    assert backend.finish(job, command=step) == "DUPLICATE"
    activity = backend.claim("async_io")
    assert not backend.claim("async_io")
    backend.finish(activity, unknown="NETWORK")
    assert backend.status(run) == "NEEDS_REVIEW"
    assert not backend.claim("async_io")
    assert not backend.claim()
    decision = str(uuid4())
    assert backend.resolve(run, decision)
    assert backend.resolve(run, decision)
    assert backend.ready(run) == 1
    assert backend.finish(backend.claim(), success="receipt") == "COMMITTED"
    assert backend.events(run) == [
        "WorkflowStarted",
        "CommandRecorded",
        "NeedsReview",
        "Resolved",
        "ActivitySucceeded",
        "WorkflowSucceeded",
    ]


def test_ac801_limit(backend: Postgres) -> None:
    first = backend.start("limited")
    job = backend.claim()
    second = backend.start("limited")
    assert job["token"]["run_id"] == first
    assert not backend.claim()
    assert backend.finish(job, success="item") == "COMMITTED"
    next_job = backend.claim()
    assert next_job["token"]["run_id"] == second
    assert backend.finish(next_job, success="item") == "COMMITTED"


async def test_ac801_sql_session(backend: Postgres) -> None:
    if backend.capabilities.shared_sql_session:
        assert await backend.transactional_start(commit=False) is False
        assert await backend.transactional_start(commit=True) is True
        assert backend.finish(backend.claim(), success="item") == "COMMITTED"
    else:
        with pytest.raises(NotImplementedError):
            await backend.transactional_start(commit=True)
