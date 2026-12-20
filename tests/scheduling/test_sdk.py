# SPDX-FileCopyrightText: Queuecumber contributors

"""Check workflow admission policies and schedule validation."""

import pytest

from queuecumber import ActivityContext, App, Client, Handler
from queuecumber.scheduling import selector


def test_ac401_input_field_paths() -> None:
    assert selector(lambda item: item) == []
    assert selector(lambda item: item.tenant.name) == ["tenant", "name"]
    for invalid in (
        lambda item: item._private,  # noqa: SLF001 - This selector must be rejected.
        lambda item: item.name.lower(),
        lambda _item, other: other.name,
    ):
        with pytest.raises(ValueError, match="use a field path"):
            selector(invalid)


def workflow(app: App | None = None, **options: object) -> Handler:
    """Return the workflow registered for the run."""

    @(app or App("lab")).workflow(name="job", **options)
    async def job(x: str) -> str:
        return x

    return job


def test_ac401() -> None:
    assert workflow(queue="gpu", version="2").definition["queue"] == "gpu"
    with pytest.raises(ValueError, match="invalid route"):
        workflow(queue="")


def test_ac402() -> None:
    assert (
        workflow(
            concurrency_key=lambda x: x,
            concurrency_limit=10,
            lock_key=lambda x: x,
        ).definition["lock_mode"]
        == "REJECT"
    )
    with pytest.raises(ValueError, match="concurrency"):
        workflow(concurrency_key=lambda x: x, concurrency_limit=0)


def test_ac403() -> None:
    assert (
        workflow(priority="high", fairness_key=lambda x: x).definition["priority"]
        == "high"
    )
    with pytest.raises(ValueError, match="invalid route"):
        workflow(priority="urgent")


def test_ac404() -> None:
    app = App("lab")
    app.rate_policy("nova", rate=1)
    assert app.rates["nova"]["burst"] == 1
    assert callable(ActivityContext.rate_limit_sync)
    with pytest.raises(ValueError, match="rate policy"):
        app.rate_policy("other", rate=0)


def test_ac405() -> None:
    app = App("lab")
    assert callable(app.schedule)
    assert callable(Client.schedule)
    with pytest.raises(ValueError, match="zone"):
        app.schedule("x", workflow(app), "x", cron="* * * * *", zone="missing")


def test_ac406() -> None:
    app = App("lab")
    with pytest.raises(ValueError, match="schedule policy"):
        app.schedule(
            "x",
            workflow(app),
            "x",
            interval=5,
            misfire="CATCH_UP",
            catch_up=0,
        )
