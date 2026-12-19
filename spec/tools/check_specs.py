"""Проверка структуры задания без сторонних пакетов. Тесты продукта запускаются отдельно."""

from __future__ import annotations

import json
import re
import sys
from graphlib import TopologicalSorter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = (
    "README.md", "AGENTS.md", "START.md", "SPEC.md", "CONSTITUTION.md",
    "PLAN.md", "TRACEABILITY.md", "PROGRESS.md", "acceptance/README.md",
    "acceptance/test_durable_recovery.py", "reference/README.md",
    "contracts/executor.proto", "contracts/openapi.yaml",
    "contracts/postgres.md", "contracts/python-sdk.md", "contracts/management.md",
    "contracts/ui.md", "contracts/operations.md",
)


def read(path: Path | str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def require(ok: object, message: str) -> None:
    if not ok:
        raise ValueError(message)


def check_local_links() -> None:
    for name in DOCS:
        require(read(name).strip(), f"Пустой файл {name}")
    docs = [ROOT / f for f in DOCS if f.endswith(".md")]
    docs.extend((ROOT / "specs").glob("*/*.md"))
    for doc in docs:
        for dest in re.findall(r"\]\(([^ )]+)\)", read(doc)):
            if dest.startswith(("https://", "http://", "#")):
                continue
            target = (doc.parent / dest.split("#")[0]).resolve()
            require(target.is_relative_to(ROOT) and target.exists(), f"{doc.name} → {dest}")


def check_snapshot() -> None:
    fixture = json.loads(read("acceptance/snapshot.json"))
    events = fixture["expected_projection"]
    require(fixture["scenario"] == "AC-111", "Неверный ID теста восстановления")
    require([e["event"] for e in events] == [
        "WorkflowStarted", "CommandRecorded", "ActivitySucceeded",
        "CommandRecorded", "ActivitySucceeded", "CommandRecorded", "TimerFired",
        "CommandRecorded", "ActivitySucceeded", "WorkflowSucceeded",
    ], "Изменился порядок событий эталона")
    require([e["step_id"] for e in events[1:-1]] == [
        "s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4"
    ], "Нарушена идентичность шагов")
    totals = fixture["expected"]
    require(events[5]["duration_ms"] == 5000 and events[4]["value"] == "creating"
            and events[8]["value"] == "available", "Проверьте таймер и ответы имитатора")
    require(events[2]["value"] == events[3]["input"] == events[7]["input"]
            == events[-1]["value"] == totals["result"], "Изменился ID снимка")
    require(totals["create_calls"] == totals["resources_created"] == 1
            and totals["status_calls"] == 2 and totals["accepted_terminal_events"] == 1
            and totals["open_commands"] == totals["live_leases"] == 0,
            "Неверные итоговые счётчики AC-111")


def check_stages() -> None:
    paths = sorted(p for p in (ROOT / "specs").glob("[0-9][0-9][0-9]-*") if p.is_dir())
    required = re.findall(r"^\| (\d{1,2}[ABC]?) \|", read("SPEC.md"), re.M)
    require(len(required) == len(set(required)) and
            {int(s.rstrip("ABC")) for s in required} == set(range(1, 41)),
            "В SPEC.md должны быть решения 1–40 без повторов")
    require(len(paths) >= 8, "Пропущен обязательный этап")
    matrix = {}
    covered: set[str] = set()
    for line in read("TRACEABILITY.md").splitlines():
        if line.startswith("| [QC-"):
            req, choices, task, deps, ac, title = map(str.strip, line.strip("|").split("|"))
            key = re.match(r"\[QC-(\d+)\]", req)
            require(key and key[1] not in matrix, f"Дубликат или ошибка в матрице {req}")
            matrix[key[1]] = (req, task, deps, ac, title)
            if choices != "База":
                covered.update(choices.split(", "))
    require(covered == set(required), f"Решения в матрице отличаются от SPEC: {covered ^ set(required)}")
    dependencies: dict[str, set[str]] = {}
    done: set[str] = set()
    for number, stage in enumerate(paths, 1):
        prefix = f"{number:03}"
        require(stage.name.startswith(prefix + "-"), f"Порядок этапов у {stage.name}")
        spec = read(stage / "spec.md")
        plan = read(stage / "plan.md")
        tasks = read(stage / "tasks.md")
        feature = read(stage / "acceptance.feature")
        require(f"make verify-{prefix}" in plan, f"Нет цели этапа {prefix}")
        require(feature.startswith(f"# language: ru\n@stage{prefix}\nФункциональность: "),
                f"Неверный заголовок Gherkin {prefix}")
        reqs = re.findall(r"^### QC-(\d+) · (.+)$", spec, re.M)
        work = re.findall(
            r"^- \[([ xX])\] \*\*T(\d+)\*\* (.+)\n"
            r"  - Требование QC-(\d+)\. Сценарий AC-(\d+)\. Зависимости ([^.\n]+)\.\n  - .+$",
            tasks, re.M,
        )
        cases = re.findall(
            r"^  @AC-(\d+) @QC-(\d+) @T(\d+)\n  Сценарий: (.+)\n"
            r"    Допустим .+\n    Когда .+\n    Тогда .+$", feature, re.M,
        )
        require(reqs and len(reqs) == len(work) == len(cases) == feature.count("  Сценарий: ")
                == tasks.count("- [") == spec.count("### QC-"),
                f"Расходится число QC / T / AC в {stage.name}")
        for (key, title), task, case in zip(reqs, work, cases, strict=True):
            tick, tid, name, qid, aid, deps = task
            require(key not in dependencies and int(key) // 100 == number, f"Ошибка ID {key}")
            require(key == tid == qid == aid and title == name and case == (key, key, key, title),
                    f"Различаются QC / T / AC для {key}")
            require(f"Приёмка **AC-{key}**. Реализация **T{key}**." in spec, f"Связи QC-{key}")
            base = f"specs/{stage.name}"
            require(matrix.get(key) == (
                f"[QC-{key}]({base}/spec.md)", f"[T{key}]({base}/tasks.md)",
                deps, f"[AC-{key}]({base}/acceptance.feature)", title,
            ), f"Расхождение с матрицей для {key}")
            require(deps == "—" or re.fullmatch(r"T\d+(, T\d+)*", deps), f"Зависимости T{key}")
            dependencies[key] = set(re.findall(r"T(\d+)", deps))
            if tick.lower() == "x":
                done.add(key)
    require(set(dependencies) == set(matrix), "В матрице есть лишние строки")
    require({k for k, deps in dependencies.items() if not deps} == {"101"},
            "T101 должна быть единственной начальной задачей")
    for key, deps in dependencies.items():
        require(deps <= dependencies.keys(), f"T{key} ссылается на отсутствующую задачу")
        require(all(int(dep)//100 <= int(key)//100 for dep in deps), f"Зависимость от будущего этапа T{key}")
        if key in done:
            require(deps <= done, f"T{key} закрыта до зависимостей")
    tuple(TopologicalSorter(dependencies).static_order())
    journal = set(re.findall(r"^\| T(\d+) \|(?: [^|\n]+ \|){4}$", read("PROGRESS.md"), re.M))
    require(done == journal, f"Чек-листы и журнал расходятся для {done ^ journal}")
    print(f"OK · {len(paths)} этапов · {len(required)} решений · {len(matrix)} связок QC/T/AC")
    print(f"Отмечено выполненными {len(done)} из {len(matrix)}. Проверена структура, без запуска продукта.")


if __name__ == "__main__":
    try:
        check_local_links()
        check_snapshot()
        check_stages()
    except (ValueError, KeyError, OSError, TypeError, IndexError) as error:
        print(f"Ошибка проверки задания: {error}", file=sys.stderr)
        sys.exit(1)
