# Отчёт по расписанию с согласованием

Запускайте [пакетную обработку файлов](files.md) по будням для подготовки отчёта. Сохраните предыдущий модуль как `files.py`. В `reports.py` зарегистрируйте workflow в том же приложении. Укажите `QUEUECUMBER_APP=reports:app` для мигратора и воркера.

```python
from files import app, batch

from queuecumber import WorkflowContext


@app.workflow(name="reports.review.v1", signals=(str,))
async def review(ctx: WorkflowContext, names: list[str]) -> str:
    counts = await batch(names)
    if -1 in counts:
        return "missing input"
    try:
        decision = await ctx.wait_signal(str, timeout=3600)
    except TimeoutError:
        return "expired"
    if decision != "approved":
        return "held"
    return "approved " + str(counts)


app.schedule(
    "warehouse.morning",
    review,
    ["a.csv"],
    tenant="shop",
    cron="0 9 * * 1-5",
    zone="Europe/Berlin",
    misfire="COALESCE",
    overlap="SKIP",
)
```

Для ручной проверки запустите `review` с `["a.csv"]` и сохраните ID. Из авторизованного процесса выполните `await client.signal(run_id, "approved", signal_id="decision-17")`. При двух строках данных результатом будет `approved [2]`. Если ответ потерялся, повторите отправку с тем же ID сигнала и значением. При позднем согласовании сначала проверьте состояние.

Расписание объединяет пропущенные моменты и пропускает пересечение с открытым запуском этого расписания. Ручная проверка независима. В рабочем отчёте выбирайте неизменяемые версии входных файлов внутри activity, сохраняйте документ вне журнала и отправляйте на согласование ссылку. После подтверждения добавьте [безопасную публикацию](../guides/recovery.md).
