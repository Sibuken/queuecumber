from bench.load import check, quantiles


def test_ac706():
    assert quantiles(range(1, 101)) == {"p50": 50, "p95": 95, "p99": 99}
    import pytest

    with pytest.raises(ValueError):
        check(["expected"], [])
    with pytest.raises(ValueError):
        check(["a"], [("a", "SUCCEEDED", 2)])
