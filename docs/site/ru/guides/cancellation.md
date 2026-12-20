# Как отменить работающий заказ

Пользователь закрыл браузер во время экспорта. Закрытие HTTP-соединения не отменяет запуск. Сохраните ID и запросите отмену, когда пользователь явно откажется от экспорта.

```python
async def request_stop(client, run_id):
    handle = await client.get_run(run_id)
    accepted = await client.cancel(run_id, timeout=5)
    return accepted, await handle.status()
```

Для закрытого запуска метод вернёт `False`. Значение `True` подтверждает приём запроса. Проверьте [конечное состояние](../concepts/lifecycle.md) отдельно. Пять секунд ограничивают ожидание ответа клиентом. Действующая activity может завершаться дольше.

## Дайте обработчику точку остановки

Пример собирает временный отчёт в памяти. При настоящем экспорте сохраняйте части под закрытым ключом, освобождайте ресурсы в `finally` и публикуйте только целый файл. Проверяйте отмену между вызовами с ограниченным временем выполнения.

```python
import asyncio
from io import StringIO

from queuecumber import ActivityContext, App

app = App("cloud")


@app.activity(name="reports.export.v1", heartbeat_timeout=5, attempt_timeout=60)
async def export(ctx: ActivityContext, rows: list[str]) -> int:
    with StringIO() as staged:
        for row in rows:
            if ctx.cancel_requested:
                return 0
            await asyncio.sleep(0.1)
            staged.write(row + "\n")
            await ctx.heartbeat()
        return len(staged.getvalue())


@app.workflow(name="reports.build.v1")
async def build(rows: list[str]) -> int:
    return await export(rows)
```

Отправьте 100 коротких строк и запросите отмену после старта activity. Состояние `CANCELLING` может быть кратким. Проверьте `CANCELLED` и отсутствие опубликованного файла. В синхронном коде используйте `ctx.heartbeat_sync()`. Задайте таймаут самого вызова провайдера, поскольку во время блокировки обработчик не может проверить флаг.

Ожидающие таймеры и ещё не начавшиеся дочерние запуски можно отменить сразу. Проверьте уже начавшиеся дочерние запуски отдельно. Состояние `NEEDS_REVIEW` по-прежнему требует проверки. Отмена не откатывает внешнюю запись и не гарантирует запуск отложенных компенсаций. Для возврата используйте [явную компенсацию](saga.md), для обслуживания воркера — [плавную остановку](../deployment/shutdown.md).
