# Пакетная обработка файлов

Поставщик отправляет каталог с CSV. Подсчитайте строки данных в каждом файле и найдите ошибки, чтобы не повторять успешную работу. Подключите один доверенный каталог `/data` ко всем воркерам только для чтения. Используйте неизменяемые имена файлов и передавайте в workflow только их список.

```python
import csv
import re
from pathlib import Path

from queuecumber import ActivityContext, ActivityError, App, WorkflowContext

app = App("cloud")


@app.activity(name="files.rows.v1", pool="isolated", idempotent=True)
def count_rows(ctx: ActivityContext, name: str) -> int:
    if not re.fullmatch(r"[a-zA-Z0-9_-]+[.]csv", name):
        raise ActivityError("INVALID_NAME")
    path = Path("/data") / name
    if not path.is_file() or path.is_symlink():
        raise ActivityError("MISSING_FILE")
    with path.open(encoding="utf-8", newline="") as stream:
        rows = csv.reader(stream)
        next(rows, None)
        count = 0
        for count, _ in enumerate(rows, 1):
            if count % 1000 == 0:
                ctx.heartbeat_sync()
    return count


@app.workflow(name="files.one.v1")
async def one(name: str) -> int:
    return await count_rows(name)


@app.workflow(name="files.batch.v1")
async def batch(ctx: WorkflowContext, names: list[str]) -> list[int]:
    rows = await ctx.gather(*(one(name) for name in names), concurrency=4)
    return [row.result if row.error is None else -1 for row in rows]
```

Создайте `a.csv` с заголовком и двумя строками. Отправьте `["a.csv", "missing.csv"]`. Ожидается `[2, -1]`. Прочитайте `await client.summary(run_id)` для сводки состояний дочерних запусков. Heartbeat сообщает об активности при обработке файла. Счётчик строк сохраняйте в приложении.

Добавьте недостающий файл, проверьте ошибки и [повторите неудачные ветви](../guides/coordination.md) с новым ключом. Ограничивайте и длину списка, и параллелизм. Окно из четырёх ограничивает число одновременно работающих ветвей этой партии. Доступную мощность определяют [слоты isolated](../deployment/scaling.md).
