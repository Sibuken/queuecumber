# Выбор пула исполнителей

Пул выбирают для каждой activity. Сам workflow всегда асинхронный и выполняется в `workflow`. Для режима Auto пропустите параметр `pool`. SDK выбирает пул по объявлению функции при регистрации.

| Работа | Функция | `pool` | Пример |
| --- | --- | --- | --- |
| Auto | `async def` | По умолчанию `async_io` | Асинхронная SQLAlchemy |
| Auto | `def` | По умолчанию `isolated` | Расчёт упаковки |
| Асинхронный ввод-вывод | `async def` | `"async_io"` | [Redis](../integrations/redis.md) |
| Блокирующий ввод-вывод | `def` | `"blocking_io"` | Синхронный клиент или чтение файла |
| Вычисления на CPU | `def` или `async def` | `"isolated"` | Поиск схемы раскроя |

Значения `"auto"`, `"io"` и `"cpu"` нельзя передать в `pool`. Долгое вычисление внутри асинхронной функции может [заблокировать цикл событий](monitoring.md). Для нагрузки на CPU используйте синхронную функцию в `isolated`.

## Объедините блокирующее чтение и расчёт

Модуль считает уникальные этикетки в небольшом неизменяемом файле, доступном каждому воркеру. Используйте только доверенные имена файлов. Для большого файла передавайте ключ объекта и возвращайте компактный результат, чтобы ограничить размер истории.

```python
from pathlib import Path

from queuecumber import App, WorkflowContext

app = App("cloud")


@app.activity(name="manifest.read.v1", pool="blocking_io", idempotent=True)
def read_labels(path: str) -> list[str]:
    return Path(path).read_text(encoding="utf-8").splitlines()


@app.activity(name="manifest.count.v1", pool="isolated", idempotent=True)
def count(labels: list[str]) -> int:
    return len(set(labels))


@app.workflow(name="manifest.v1")
async def manifest(ctx: WorkflowContext, path: str) -> int:
    return await count(await read_labels(path))
```

## Проверьте оба пула на реальном запуске

В корне репозитория запустите [примеры раскроя стали](https://github.com/Sibuken/queuecumber/tree/master/examples/workloads) с uv, Python 3.14 и Docker Compose.

```bash
uv run --project examples --locked python -m examples.stack io
uv run --project examples --locked python -m examples.stack cpu
uv run --project examples --locked python -m examples.stack mixed
```

Асинхронная activity читает заявки двух складов. Изолированная activity выбирает отрезки 7200 и 4800 мм из прутка длиной 12000 мм. Смешанный пример проверяет порядок пулов в журнале. Если чтение и расчёт замедляются по разным причинам, настройте [число процессов](../deployment/scaling.md) для каждого пула отдельно.
