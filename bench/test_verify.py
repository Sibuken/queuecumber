# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Exercise the verify-007 driver without running the workload."""

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from bench import verify
from tests.release.lab import Lab


@pytest.fixture
def runner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record subprocess requests without launching the release lab."""
    monkeypatch.chdir(tmp_path)
    calls = []

    def execute(command: list[str], *, env: dict, check: bool) -> SimpleNamespace:
        assert not check
        calls.append(command[-1])
        if "QC_LAB_DIR" in env:
            Path(env["QC_LAB_DIR"]).mkdir()
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(verify.subprocess, "run", execute)
    return calls


def test_ac706_driver(runner: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    def report(paths: list[Path]) -> tuple[str, list[str]]:
        assert [p.name for p in paths] == [
            "soak",
            "bench",
            "test-observers",
            "test-recovery-latency",
            "bench-cold",
        ]
        assert len({p.parent for p in paths}) == 1
        return "metrics", []

    monkeypatch.setattr(verify, "summarize", report)
    for _ in range(2):
        runner.clear()
        assert verify.main() == 0
        assert runner == [
            "tools/check_contracts.py",
            "test-supply",
            "soak",
            "bench",
            *(f"verify-{i:03d}" for i in range(1, 7)),
            "test-compose",
            "test-k8s",
            "test-adapters",
            "test-restore",
            "test-pitr",
            "test-faults",
            "test-observers",
            "test-recovery-latency",
            "bench-cold",
        ]
    summaries = list(Path("reports").glob("verify-007-*/summary.md"))
    assert len(summaries) == 2
    for path in summaries:
        assert "metrics" in path.read_text()
        assert (
            json.loads(path.with_name("steps.json").read_text())["status"] == "passed"
        )


@pytest.mark.usefixtures("runner")
def test_ac706_driver_partial() -> None:
    assert verify.main() == 1
    assert "No series" in next(Path("reports").glob("*/summary.md")).read_text()


def test_ac706_driver_failure(
    runner: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(command: list[str], *, env: dict, check: bool) -> SimpleNamespace:
        assert not check
        assert "QC_LAB_DIR" in env or command[-1] not in verify.LABS
        runner.append(command[-1])
        return SimpleNamespace(returncode=7 if command[-1] == "soak" else 0)

    monkeypatch.setattr(verify.subprocess, "run", fail)
    assert verify.main() == 7
    assert runner[-1] == "soak"
    journal = json.loads(next(Path("reports").glob("*/steps.json")).read_text())
    assert journal["status"] == "failed"
    assert journal["steps"][-1]["exit_code"] == 7
    assert "soak" in next(Path("reports").glob("*/summary.md")).read_text()


def test_ac706_lab_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "soak"
    monkeypatch.setenv("QC_LAB_DIR", str(path))
    assert Lab().path == path
    with pytest.raises(FileExistsError):
        Lab()


def test_ac706_real_make_partial(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run a real child make and a Lab constructor without Docker setup."""
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join(map(str, [Path.cwd(), Path.cwd() / "python"])),
    )
    monkeypatch.chdir(tmp_path)
    script = (
        'from tests.release.lab import Lab; (Lab().path / "profiles.jsonl").touch()'
    )
    (tmp_path / "Makefile").write_text(
        f"""soak:
	"{sys.executable}" -c '{script}'
bench:
	@exit 9
""",
    )
    monkeypatch.setattr(verify, "CHECKS", ("soak", "bench", "test-faults"))
    assert verify.main() != 0
    (root,) = Path("reports").iterdir()
    assert (root / "soak/profiles.jsonl").exists()
    journal = json.loads((root / "steps.json").read_text())
    assert [step["target"] for step in journal["steps"]] == ["soak", "bench"]
    assert journal["steps"][0]["exit_code"] == 0
    assert journal["steps"][1]["exit_code"] != 0
    assert "No series" in (root / "summary.md").read_text()


@pytest.mark.usefixtures("runner")
def test_ac706_invalid_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def corrupt(_paths: list[Path]) -> None:
        msg = "Duplicate measurement"
        raise ValueError(msg)

    monkeypatch.setattr(verify, "summarize", corrupt)
    assert verify.main() == 2
    path = next(Path("reports").glob("*/summary.md"))
    assert "Duplicate measurement" in path.read_text()
    assert json.loads(path.with_name("steps.json").read_text())["status"] == "failed"
