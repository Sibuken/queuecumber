"""AC-706. Paired windows around a worker loss in the six-hour lab."""

import re
from statistics import fmean

WINDOW = 20


def mib(usage: str) -> float:
    match = re.fullmatch(r"([0-9.]+)(B|KiB|MiB|GiB|TiB)", usage.split("/")[0].strip())
    if not match:
        raise ValueError(f"Неизвестный формат памяти Docker {usage}")
    return (
        float(match[1])
        * {"B": 2**-20, "KiB": 2**-10, "MiB": 1, "GiB": 1024, "TiB": 1024**2}[match[2]]
    )


def impact(data: list[dict], fault: dict, missing: list[str]) -> str:
    offsets = {}
    for row in data:
        offset = round((row["at"] - fault["at"]) / 60)
        if abs(offset) <= WINDOW:
            if offset in offsets:
                raise ValueError("Повтор замера в окне потери воркера")
            offsets[offset] = row
    if len(offsets) != 2 * WINDOW + 1:
        missing.append(f"Потеря воркера — замеров {len(offsets)} из {2 * WINDOW + 1}")
        return ""
    transition = offsets[0]
    if transition["at"] < fault["at"]:
        raise ValueError("Нет замера сразу после потери воркера")
    lost = fault["lost"]
    if len(transition["workers"]) != 1:
        raise ValueError("После потери ожидается один воркер")
    kept = transition["workers"][0]["Container"]
    if lost == kept:
        raise ValueError("Остановленный воркер остался активным")
    for offset, row in offsets.items():
        expected = {lost, kept} if offset < 0 else {kept}
        ids = [worker["Container"] for worker in row["workers"]]
        if len(ids) != len(expected) or set(ids) != expected:
            raise ValueError(f"Изменился состав воркеров на минуте {offset:+d}")

    before = [offsets[i] for i in range(-WINDOW, 0)]
    after = [offsets[i] for i in range(1, WINDOW + 1)]
    lines = [
        "## Потеря воркера",
        f"Остановлен `{lost[:12]}`, остался `{kept[:12]}`. "
        f"Первый замер через {transition['at'] - fault['at']:.2f} с, "
        f"очередь {transition['queue']}, соединений {transition['connections']}.",
        f"По {WINDOW} минутных замеров с каждой стороны. Первый замер после остановки исключён из обоих интервалов. "
        "Показаны средние, если не указано иное. Изменение CPU дано в процентных пунктах.",
        "Показатель | До | После | Разница\n---|---:|---:|---:",
    ]

    def add(label, measure, aggregate=fmean):
        left, right = (
            aggregate(measure(row) for row in window) for window in (before, after)
        )
        lines.append(f"{label} | {left:.2f} | {right:.2f} | {right - left:+.2f}")

    def total(row, key, convert, only_kept=False):
        return sum(
            convert(w[key])
            for w in row["workers"]
            if not only_kept or w["Container"] == kept
        )

    def cpu(value):
        return float(value.removesuffix("%"))

    add("Воркеры", lambda r: len(r["workers"]))
    add("CPU группы, %", lambda r: total(r, "CPUPerc", cpu))
    add("CPU оставшегося воркера, %", lambda r: total(r, "CPUPerc", cpu, True))
    add("Память Docker, МиБ", lambda r: total(r, "MemUsage", mib))
    add("Память оставшегося воркера, МиБ", lambda r: total(r, "MemUsage", mib, True))
    if all("rss_kib" in w for row in before + after for w in row["workers"]):
        add("Сумма RSS, МиБ", lambda r: total(r, "rss_kib", float) / 1024)
    else:
        lines.append("Сумма RSS, МиБ | — | — | —")
    add("Соединения PostgreSQL", lambda r: r["connections"])
    add("Готовые команды", lambda r: r["queue"])
    add("Максимум очереди", lambda r: r["queue"], max)
    add("Замеры с непустой очередью", lambda r: r["queue"] > 0, sum)
    lines.append("\nМинутные снимки могут пропустить короткие пики между замерами.")
    return "\n\n".join(lines[:3]) + "\n\n" + "\n".join(lines[3:])
