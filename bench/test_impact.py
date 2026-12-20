"""AC-706. Compare matched intervals around a recorded container loss."""

import pytest

from bench.impact import impact, mib


def samples():
    def worker(cid, cpu):
        return dict(
            Container=cid, CPUPerc=f"{cpu}%", MemUsage="0.25GiB / 4GiB", rss_kib=1024
        )

    return [
        dict(
            at=i * 60 + 1,
            workers=[worker("lost", 10), worker("kept", 20)]
            if i < 20
            else [worker("kept", 90 if i == 20 else 30)],
            connections=19 if i < 20 else 13,
            queue=9 if i == 20 else int(i == 22),
        )
        for i in range(41)
    ]


EVENT = dict(at=1200, lost="lost")


def test_ac706_impact():
    missing = []
    text = impact(samples(), EVENT, missing)
    assert not missing
    assert "CPU оставшегося воркера, % | 20.00 | 30.00 | +10.00" in text
    assert "Память Docker, МиБ | 512.00 | 256.00 | -256.00" in text
    assert "Сумма RSS, МиБ | 2.00 | 1.00 | -1.00" in text
    assert "Максимум очереди | 0.00 | 1.00 | +1.00" in text
    assert "очередь 9" in text
    assert mib("1024KiB / 2GiB") == 1
    with pytest.raises(ValueError):
        mib("unknown")


def test_ac706_partial_impact():
    missing = []
    assert not impact(samples()[:-1], EVENT, missing)
    assert missing
    rows = samples()
    for row in rows:
        for worker in row["workers"]:
            worker.pop("rss_kib")
    assert "Сумма RSS, МиБ | — | — | —" in impact(rows, EVENT, [])
    rows[-1]["workers"][0]["Container"] = "replacement"
    with pytest.raises(ValueError):
        impact(rows, EVENT, [])
