# SPDX-FileCopyrightText: Queuecumber contributors

"""AC-706. Run the release checks and summarize only this invocation's labs."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from bench.report import summarize

MEASUREMENTS = (
    "soak",
    "bench",
    "test-observers",
    "test-recovery-latency",
    "bench-cold",
)
RELEASE_TESTS = (
    "test-compose",
    "test-k8s",
    "test-adapters",
    "test-restore",
    "test-pitr",
    "test-faults",
)
LABS = {*MEASUREMENTS, *RELEASE_TESTS}
CHECKS = (
    "contracts",
    "test-supply",
    "soak",
    "bench",
    *(f"verify-{i:03d}" for i in range(1, 7)),
    *RELEASE_TESTS,
    *MEASUREMENTS[2:],
)


def now() -> str:
    """Return a timestamp for a verification step."""
    return datetime.now(UTC).isoformat()


def publish(path: Path, text: str) -> None:
    """Publish the results of this verification run."""
    temporary = path.with_suffix(".tmp")
    temporary.write_text(text)
    temporary.replace(path)


def _command(target: str) -> list[str]:
    return (
        [sys.executable, "tools/check_contracts.py"]
        if target == "contracts"
        else ["make", target]
    )


def _report(root: Path, code: int, status: str) -> tuple[str, int, str]:
    paths = [root / name for name in MEASUREMENTS if (root / name).is_dir()]
    try:
        report, missing = summarize(paths)
        absent = [name for name in MEASUREMENTS if not (root / name).is_dir()]
        if absent:
            report += "\n\nMissing measurement directories — " + ", ".join(absent)
        if not code and (missing or absent):
            status = "incomplete"
            code = 1
    except (ValueError, KeyError, TypeError, IndexError, OSError) as exc:
        report = f"Data verification failed — {exc}"
        code = code or 2
        status = "failed"
    return report, code, status


def main() -> int:
    """Run the benchmark driver and report its outcome."""
    root = Path("reports") / f"verify-007-{uuid4().hex[:16]}"
    root.mkdir(parents=True)
    print(root, flush=True)
    steps = []
    journal: dict = {"status": "running", "started": now(), "steps": steps}

    def save() -> None:
        publish(root / "steps.json", json.dumps(journal, indent=2) + "\n")

    code = 0
    for target in CHECKS:
        command = _command(target)
        env = os.environ.copy()
        env.pop("QC_LAB_DIR", None)
        step: dict = {"target": target, "started": now(), "exit_code": None}
        if target in LABS:
            env["QC_LAB_DIR"] = str(root / target)
            step["directory"] = target
        steps.append(step)
        save()
        print(f"[{len(steps)}/{len(CHECKS)}] {target}", flush=True)
        try:
            code = subprocess.run(command, check=False, env=env).returncode
        except KeyboardInterrupt:
            code = 130
        except OSError as exc:
            print(exc, file=sys.stderr)
            code = 127
        step.update(finished=now(), exit_code=code)
        save()
        if code:
            break

    status = "failed" if code else "passed"
    report, code, status = _report(root, code, status)
    journal.update(status=status, finished=now(), exit_code=code)
    table = "\n".join(
        f"{step['target']} | {step['started']} | {step['finished']} | "
        f"{step['exit_code']}"
        for step in steps
    )
    passed = sum(step["exit_code"] == 0 for step in steps)
    summary = f"""# verify-007 · {status}

Successful steps {passed} of {len(CHECKS)}. Exit code {code}.

Step | Start UTC | End UTC | Code
---|---|---|---:
{table}

{report}
"""
    publish(root / "summary.md", summary)
    save()
    print(root / "summary.md", status, flush=True)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
