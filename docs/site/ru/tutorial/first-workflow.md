# Первый workflow

На склад поступил заказ `box-17`. Подождём две секунды, пока упаковщик подготовится, затем сформируем этикетку. Если клиент потеряет ответ, он должен получить результат повторным запросом без второго заказа.

Понадобятся Git и Docker Compose v2 с поддержкой `--wait`. Используйте версию проекта с файлом `examples/labels.compose.yaml`. Если исходники уже на месте, пропустите первые две команды и работайте из корня репозитория.

## 1. Запустите воркер

```bash
git clone https://github.com/Sibuken/queuecumber.git
cd queuecumber
docker compose -f examples/labels.compose.yaml build worker
docker compose -f examples/labels.compose.yaml up -d --wait worker
```

При первой сборке Docker компилирует Rust. Compose запускает PostgreSQL, один раз применяет миграции и ждёт готовности воркера. Контейнер `migrate` после успешной миграции завершает работу с кодом 0.

## 2. Отправьте заказ

```bash
docker compose -f examples/labels.compose.yaml run --rm --no-deps client
```

В первой строке результата появится UUID, во второй — `READY / BOX-17`. Скопируйте UUID и выполните команду ещё раз. Новый процесс клиента выведет тот же UUID и ту же этикетку. На этот раз ответ может прийти сразу, ведь первый запуск уже завершился.

## 3. Прочитайте код

Откройте `examples/labels.py`. Вот два обработчика, которые только что выполнил воркер.

```python
import asyncio

from sqlalchemy.ext.asyncio import create_async_engine

from queuecumber import App, Client, WorkflowContext
from queuecumber.settings import JournalSettings

app = App("cloud")


@app.activity(name="orders.label.v1", idempotent=True)
async def label(order: str) -> str:
    """Format a printable order label."""
    return f"READY / {order.upper()}"


@app.workflow(name="orders.pack.v1")
async def pack(ctx: WorkflowContext, order: str) -> str:
    """Prepare the order for dispatch."""
    await ctx.sleep(seconds=2)
    return await label(order)
```

Функция `pack` задаёт порядок шагов. Время срабатывания таймера хранится в PostgreSQL, а исполнитель Python во время ожидания свободен. Функция `label` возвращает строку. Её безопасно повторить, поскольку она только вычисляет значение. Для печати на реальном принтере уже понадобится защита от повторной печати.

Клиент вызывает `await client.start(pack, "box-17", idempotency_key="pack-box-17")`. Ключ связывает две отправки одного заказа. У другого заказа должен быть свой ключ.

## 4. Проверьте историю

```bash
docker compose -f examples/labels.compose.yaml exec -T db psql -U qc -c \
  "SELECT seq, data->>'event' AS event FROM queuecumber.history ORDER BY seq"
```

Найдите единственное событие `WorkflowStarted` и последнее событие `WorkflowSucceeded`. Между ними записаны решения и результаты шагов. По этим записям воркер восстанавливает ход выполнения после перезапуска.

Если воркер не запустился, выполните `docker compose -f examples/labels.compose.yaml logs migrate worker`. Если клиент не дождался результата, проверьте готовность воркера и повторите ту же команду клиента.

## 5. Удалите учебный стенд

Команда удалит контейнеры урока и их базу данных. Если нужна история, сохраните её заранее.

```bash
docker compose -f examples/labels.compose.yaml down -v
```

Дальше можно [проследить за воспроизведением заказа](../concepts/execution.md) или [подключить своего клиента](../guides/start.md).

Продолжите пример склада и [примите заказ через FastAPI](../integrations/fastapi.md).
