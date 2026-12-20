"""AC-706. Summarize selected lab directories without starting a lab."""

import argparse
import json
import re
from pathlib import Path

from bench.audit import audit, compare
from bench.cold import REASONS, REPEATS, durations
from bench.impact import impact
from bench.load import quantiles

LATENCIES = (
    "sdk_python",
    "commit_python",
    "sdk_commit",
    "queue",
    "executor",
    "end_to_end",
    "timer",
)
SERIES = [
    f"{n}-{kind}{suffix}"
    for n in (1, 2, 4, 8)
    for kind in ("empty", "io")
    for suffix in ("", "-burst")
]
REQUIRED = ["warmup", *SERIES, "soak", "observers-0", "observers-1", "observers-10"]


def read_rows(folder, name):
    path = folder / f"{name}.jsonl"
    if not path.exists():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def environment(folder):
    log = folder / "commands.log"
    if not log.exists():
        return "—", "—", "—"
    text = log.read_text()

    def find(pattern):
        match = re.search(pattern, text, re.M)
        return match[1] if match else "—"

    return (
        find(r"^git rev-parse HEAD\n([a-f0-9]{12})"),
        find(r"^Python (\d+\.\d+\.\d+)"),
        find(r"^docker info --format .*\n([\d. ]+)"),
    )


def percentiles(values):
    return " / ".join(str(values.get(p, "—")) for p in ("p50", "p95", "p99"))


def profile_tables(rows, profiles, missing, targets):
    details = []
    if rows:
        details.append(
            "Серия | Запуски | Цель/с | Факт/с | Очередь | Разбор, с | WAL, Б/запуск | Пустые захваты ≈ | Потери аренды | Ошибки | Открыто | Без лога\n"
            "---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:\n"
            + "\n".join(
                f"{r['name']} | {r['runs']} | {r['target']:g} | {r['throughput']:.2f} | {r['backlog']} | {r['drain_seconds']:.2f} | {r['wal_per_run']:.0f} | {r['empty_claims']} | {r['expired']} | {r['errors']} | {r['open']} | {r['missing_logs']}"
                for r in rows
            )
        )
        timing = [
            "Серия | SDK → Python | Commit → Python | SDK → commit | Очередь | Исполнитель | Полный путь | Таймер | Погрешность, мс",
            "---|---|---|---|---|---|---|---|---:",
        ]
        for row in rows:
            name, ms = row["name"], row["ms"]
            if name in profiles and name in REQUIRED:
                raise ValueError(f"Повтор серии {name}. Выберите один запуск.")
            profiles.add(name)
            if row["errors"] or row["open"] or not row["runs"]:
                raise ValueError(f"{name} — проверьте число завершённых запусков")
            if name in REQUIRED:
                for key in LATENCIES:
                    if not all(p in ms.get(key, {}) for p in ("p50", "p95", "p99")):
                        missing.append(f"{name} — нет квантилей {key}")
                if row["missing_logs"]:
                    missing.append(
                        f"{name} — нет логов у {row['missing_logs']} запусков"
                    )
            if name == "1-empty":
                if row["runs"] < 10000:
                    missing.append("Прогретый путь — меньше 10 000 запусков")
                for key, limit in [("p95", 50), ("p99", 150)]:
                    value = ms.get("sdk_python", {}).get(key)
                    if value is not None and value > limit:
                        targets.append(
                            f"{name} — {key} {value} мс при цели ≤ {limit} мс"
                        )
            timing.append(
                " | ".join(
                    [
                        name,
                        *(percentiles(ms.get(k, {})) for k in LATENCIES),
                        f"{row['clock_error_ms']:.3f}",
                    ]
                )
            )
        details.append("\n".join(timing))
    return details


def resource_table(data):
    return (
        "Минута | Воркеры | CPU суммарно, % | Память Docker по воркерам | Сумма RSS по воркерам, КиБ | Соединения | Очередь\n---:|---:|---:|---|---|---:|---:\n"
        + "\n".join(
            f"{(s['at'] - data[0]['at']) / 60:.1f} | {len(s['workers'])} | "
            f"{sum(float(w['CPUPerc'].rstrip('%')) for w in s['workers']):.1f} | "
            + ", ".join(w["MemUsage"].split(" / ")[0] for w in s["workers"])
            + " | "
            + ", ".join(str(w.get("rss_kib", "—")) for w in s["workers"])
            + f" | {s['connections']} | {s['queue']}"
            for s in data
        )
    )


def cold_table(rows, missing):
    labels = {
        "detection": "Обнаружение спроса",
        "container": "От обнаружения до старта контейнера",
        "postgres": "Подключение ядра к PostgreSQL",
        "python": "Запуск Python до Ready",
        "claim": "От старта контейнера до захвата",
        "executor": "От захвата до входа в Python",
        "total": "От готовности работы до входа в Python",
    }
    groups = {reason: [] for reason in REASONS}
    seen = set()
    for row in rows:
        if row["run"] in seen:
            raise ValueError("Повтор холодного старта")
        seen.add(row["run"])
        if row["reason"] not in groups:
            raise ValueError("Неизвестный источник пробуждения")
        groups[row["reason"]].append(durations(row))
    lines = [
        "## Холодный старт Compose, мс",
        "",
        "Подключение к PostgreSQL и запуск Python входят во время до захвата. "
        "При числе замеров меньше 20 p95 и p99 равны максимуму.",
        "",
        "Причина | Замеров | Этап | p50 / p95 / p99",
        "---|---:|---|---:",
    ]
    for reason, samples in groups.items():
        if len(samples) != REPEATS:
            missing.append(f"Холодный старт {reason} — {len(samples)} из {REPEATS}")
        if samples:
            for key, label in labels.items():
                values = quantiles(sample[key] for sample in samples)
                lines.append(
                    f"{reason} | {len(samples)} | {label} | {percentiles(values)}"
                )
    return "\n".join(lines) if rows else ""


def summarize(folders):
    missing, targets, details = [], [], []
    profiles = set()
    seen_runs = set()
    cold = []
    recovery = {}
    visibility = {}
    samples = []
    versions = set()
    if len({folder.resolve() for folder in folders}) != len(folders):
        raise ValueError("Каталог указан дважды")
    for folder in folders:
        if not folder.is_dir():
            raise ValueError(f"Нет каталога {folder}")
        commit, python, host = environment(folder)
        versions.add((commit, python))
        details.extend(
            [
                f"## {folder.name}",
                f"Git HEAD | Python | Docker (CPU, байты RAM, версия)\n---|---|---\n{commit} | {python} | {host}",
            ]
        )
        for config in read_rows(folder, "config"):
            details.append(
                f"PostgreSQL {config.get('db_version', '—')} · Python SDK {config.get('host_python', '—')} · "
                f"Соединения до нагрузки {config.get('connections', '—')} · Образ `{config.get('image', '—')}`"
            )
        rows = read_rows(folder, "profiles")
        details.extend(profile_tables(rows, profiles, missing, targets))
        result = audit(
            folder,
            rows,
            read_rows(folder, "samples"),
            read_rows(folder, "timers"),
            seen_runs,
            missing,
        )
        if rows:
            details.append(result)
        cold.extend(read_rows(folder, "cold"))
        for row in read_rows(folder, "recovery"):
            if row["run"] in recovery:
                raise ValueError("Повтор измерения восстановления")
            recovery[row["run"]] = row["seconds"]
        for row in read_rows(folder, "visibility"):
            n = row["observers"]
            if n in visibility:
                raise ValueError(f"Повтор измерения видимости для {n}")
            compare(
                f"observers-{n}",
                "visibility",
                row.get("ms", {}),
                row["samples"],
                missing,
            )
            visibility[n] = row["samples"]
        data = read_rows(folder, "resources")
        if data and not any(r["name"] == "smoke" for r in rows):
            if samples:
                raise ValueError("Выберите один длительный опыт")
            samples = data
            previous = -1
            gaps = []
            for item in data:
                minute = item.get("minute", round((item["at"] - data[0]["at"]) / 60))
                if minute <= previous or not 0 <= minute < 360:
                    raise ValueError(
                        f"Повтор минуты или нарушение порядка в resources.jsonl — {minute}"
                    )
                gaps.extend(range(previous + 1, minute))
                previous = minute
            if gaps:
                missing.append("Пропущены минуты " + ", ".join(map(str, gaps)))
            details.append(resource_table(data))
            if any(
                not sample["workers"]
                or any("rss_kib" not in w for w in sample["workers"])
                for sample in samples
            ):
                missing.append("Нет полного ряда RSS процессов")
            for event, description in [
                ("rollout", "Смена сборки"),
                ("faults", "Потеря воркера"),
            ]:
                records = read_rows(folder, event)
                if not records:
                    missing.append(f"{description} — нет записи")
                if len(records) > 1:
                    raise ValueError(f"{description} — повтор события")
                for record in records:
                    minute = (record["at"] - data[0]["at"]) / 60
                    details.append(f"{description} на минуте {minute:.1f}.")
                    if event == "faults" and (
                        comparison := impact(data, record, missing)
                    ):
                        details.append(comparison)
    absent = [name for name in REQUIRED if name not in profiles]
    if absent:
        missing.append("Нет серий " + ", ".join(absent))
    if len(samples) != 360:
        missing.append(f"Минутные замеры — {len(samples)} из 360")
    if table := cold_table(cold, missing):
        details.append(table)
    if len(recovery) != 20:
        missing.append(f"Восстановление — {len(recovery)} из 20")
    if recovery:
        details.append(
            f"## Восстановление, с\n\n{percentiles(quantiles(recovery.values()))}"
        )
        late = sum(t > 40 for t in recovery.values())
        if late:
            targets.append(f"Восстановление дольше 40 с — {late} из {len(recovery)}")
    for n in (1, 10):
        values = visibility.get(n, [])
        if len(values) != n * 25:
            missing.append(f"Видимость для {n} — {len(values)} из {n * 25} измерений")
        if values:
            ms = quantiles(values)
            details.append(f"## Видимость для {n}, мс\n\n{percentiles(ms)}")
            if ms["p95"] > 2000:
                targets.append(
                    f"Видимость для {n} — p95 {ms['p95']} мс при цели ≤ 2000 мс"
                )
    if (
        samples
        and samples[-1]["at"] - samples[0]["at"] < 358 * 60
        and len(samples) >= 360
    ):
        missing.append("Минутные замеры не покрывают длительный опыт")
    if len(versions) > 1:
        missing.append("Версии сборок различаются. Сравнивайте серии раздельно.")
    if any("—" in pair for pair in versions):
        missing.append("Не установлена версия Python или Git HEAD")
    summary = [
        "# Нагрузка Queuecumber",
        "## Полнота данных",
        "\n".join(f"- {item}" for item in missing)
        or "Все ожидаемые серии представлены.",
        "## Отклонения от ориентиров",
        "\n".join(f"- {item}" for item in targets)
        or "Пока нет зарегистрированных превышений.",
        "Задержки указаны в мс как p50 / p95 / p99. Прочерк означает отсутствие данных. "
        "Git HEAD сам по себе не подтверждает чистоту рабочей копии. "
        "Решение о приёмке требует сверки исходных данных и журнала испытаний.",
    ]
    return "\n\n".join(summary + details), missing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", type=Path, nargs="+")
    parser.add_argument(
        "--strict", action="store_true", help="Exit 1 on incomplete data"
    )
    args = parser.parse_args()
    try:
        text, missing = summarize(args.folders)
    except (ValueError, KeyError, TypeError, IndexError, OSError) as exc:
        parser.error(f"Ошибка сверки данных — {exc}")
    print(text)
    if args.strict and missing:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
