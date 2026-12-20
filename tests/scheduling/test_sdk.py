import pytest

from queuecumber import ActivityContext, App, Client
from queuecumber.scheduling import selector


def test_ac401_input_field_paths():
    assert selector(lambda item: item) == []
    assert selector(lambda item: item.tenant.name) == ["tenant", "name"]
    for invalid in (
        lambda item: item._private,
        lambda item: item.name.lower(),
        lambda item, other: other.name,
    ):
        with pytest.raises(ValueError, match="use a field path"):
            selector(invalid)


def workflow(app=None, **options):
    @(app or App("lab")).workflow(name="job", **options)
    async def job(x: str) -> str:
        return x

    return job


def test_ac401():
    assert workflow(queue="gpu", version="2").definition["queue"] == "gpu"
    with pytest.raises(ValueError):
        workflow(queue="")


def test_ac402():
    assert (
        workflow(
            concurrency_key=lambda x: x, concurrency_limit=10, lock_key=lambda x: x
        ).definition["lock_mode"]
        == "REJECT"
    )
    with pytest.raises(ValueError):
        workflow(concurrency_key=lambda x: x, concurrency_limit=0)


def test_ac403():
    assert (
        workflow(priority="high", fairness_key=lambda x: x).definition["priority"]
        == "high"
    )
    with pytest.raises(ValueError):
        workflow(priority="urgent")


def test_ac404():
    app = App("lab")
    app.rate_policy("nova", rate=1)
    assert app.rates["nova"]["burst"] == 1 and callable(ActivityContext.rate_limit_sync)
    with pytest.raises(ValueError):
        app.rate_policy("other", rate=0)


def test_ac405():
    app = App("lab")
    assert callable(app.schedule) and callable(Client.schedule)
    with pytest.raises(ValueError):
        app.schedule("x", workflow(app), "x", cron="* * * * *", zone="missing")


def test_ac406():
    app = App("lab")
    with pytest.raises(ValueError):
        app.schedule(
            "x", workflow(app), "x", interval=5, misfire="CATCH_UP", catch_up=0
        )
