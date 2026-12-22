# SPDX-FileCopyrightText: Queuecumber contributors

"""Validate CPU attribution independently of the disposable Docker lab."""

from unittest.mock import Mock

import pytest

from bench.capacity import cpu, cpu_costs, process_cpu


def test_supervisor_and_executors_exclude_health_probes() -> None:
    lines = [
        f"{pid} ({name}) S {parent} " + "0 " * 9 + "30 12 0 0 0 0 0 0 123"
        for pid, name, parent in (
            (1, "docker-init", 0),
            (6, "queuecumber", 1),
            (7, "python", 6),
            (8, "python", 0),
        )
    ]
    assert process_cpu("w", lines) == {"rust/w/6/123": 0.42, "python/w/7/123": 0.42}
    with pytest.raises(ValueError, match="supervisor"):
        process_cpu("w", lines[2:])
    with pytest.raises(ValueError, match="executor"):
        process_cpu("w", lines[:2])


def test_normalized_cpu_rejects_restarts() -> None:
    before = {"postgres": 10.0, "rust/w/1/5": 3.0, "python/w/2/6": 7.0}
    after = {"postgres": 12.0, "rust/w/1/5": 3.2, "python/w/2/6": 7.5}
    assert cpu_costs(before, after, 1000) == {"postgres": 2, "rust": 0.2, "python": 0.5}
    with pytest.raises(ValueError, match="decreased"):
        cpu_costs(after, before, 1000)
    with pytest.raises(ValueError, match="changed"):
        cpu_costs(before, after | {"python/w/2/9": 0.1}, 1000)


def test_missing_database_counter_preserves_process_costs() -> None:
    lab = Mock()
    lab.cmd.side_effect = [
        "usage_usec 1230000",
        "cat: cpu.stat: No such file or directory",
    ]
    available = cpu(lab, [])
    missing = cpu(lab, [])
    assert available["postgres"] == 1.23
    for before, after in [
        (available, missing),
        (missing, available),
        (missing, missing),
    ]:
        assert cpu_costs(
            before | {"rust/w/1": 1.0, "python/w/2": 0.1},
            after | {"rust/w/1": 2.0, "python/w/2": 0.3},
            100,
        ) == {"postgres": None, "rust": 10, "python": 2}
