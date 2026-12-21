# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Validate the worker scheduling counters independently of the lab."""

import pytest

from bench.pg_stats import postgres_table


def test_ac706_per_run_cost_and_resets() -> None:
    start = {
        "at": 1,
        "database": {"stats_reset": None},
        "functions": {"claim": {"calls": 100}},
        "tables": {"runs": {"scanned": 200}},
    }
    end = {
        "at": 5,
        "database": {"stats_reset": None},
        "functions": {
            "claim": {"calls": 130},
            "blocked": {"calls": 2000},
            "finish": {"calls": 4},
        },
        "tables": {"runs": {"scanned": 3200}},
    }
    row = {"name": "burst", "runs": 2, "start": start, "end": end}
    assert "burst | 4 | 15.00 | 1000.00 | 1500.00" in postgres_table([row])[0]
    assert not postgres_table([])
    with pytest.raises(ValueError, match="Invalid PostgreSQL"):
        postgres_table([row, row])
    with pytest.raises(ValueError, match="decreased"):
        postgres_table([row | {"end": end | {"functions": None}}])
    with pytest.raises(ValueError, match="reset"):
        postgres_table([row | {"end": end | {"database": {"stats_reset": "now"}}}])
