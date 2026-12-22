# Чтение остатков через пул соединений Redis

Склад хранит количество товара в Redis. Чтобы запланировать отправку, workflow вызывает activity, которая читает остаток. При воспроизведении workflow получит сохранённый результат, даже если на складе уже другое количество.

## 1. Откройте пул на процесс исполнителя

Установите `redis` в Python-окружение всех процессов, которые импортируют обработчики, включая мигратор и воркер. Сохраните модуль в `inventory.py`. Передайте воркеру `REDIS_URL` через настройки секретов. Для упражнения возьмите временную базу Redis.

```python
import os
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import ConnectionError, TimeoutError

from queuecumber import (
    ActivityContext,
    App,
    Client,
    RetryPolicy,
    TemporaryFailure,
    WorkflowContext,
)
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    redis_url: SecretStr = SecretStr(os.environ["REDIS_URL"])


app = App("cloud")


@app.lifespan(pool="async_io")
async def inventory():
    client = Redis.from_url(
        Settings().redis_url.get_secret_value(),
        max_connections=4,
        socket_connect_timeout=1,
        socket_timeout=2,
        decode_responses=True,
    )
    try:
        yield client
    finally:
        await client.aclose()


@app.activity(
    name="stock.read.v1",
    pool="async_io",
    idempotent=True,
    attempt_timeout=10,
    retry=RetryPolicy(max_attempts=3),
)
async def read_stock(ctx: ActivityContext, sku: str) -> int:
    try:
        count = await ctx.resources.get(f"stock:{sku}")
    except (ConnectionError, TimeoutError) as exc:
        raise TemporaryFailure() from exc
    if count is None:
        raise ValueError("Missing stock count")
    return int(count)


@app.workflow(name="stock.check.v1")
async def stock(ctx: WorkflowContext, sku: str) -> int:
    return await read_stock(sku)
```

`Redis.from_url` создаёт клиент с собственным [пулом соединений](https://redis.readthedocs.io/en/stable/examples/asyncio_examples.html). Каждый исполнитель `async_io` входит в lifespan один раз. Если обработчик lifespan один, в `ctx.resources` доступно значение из `yield`. При нескольких обработчиках одного пула вы получите кортеж в порядке регистрации. При штатном завершении процесса клиент закрывается.

## 2. Проверьте остаток

Задайте `QUEUECUMBER_APP=inventory:app` для мигратора и воркера. Возьмите пустой журнал и [настройте запуск на хосте](../deployment/host.md). В консоли тестовой базы Redis выполните `SET stock:BOX-17 11`. Вызовите `await check(engine)` с асинхронным движком SQLAlchemy для журнала.

```python
async def check(engine) -> int:
    client = Client(app, "cloud", "shop", engine)
    run = await client.start(stock, "BOX-17", idempotency_key="stock-check-1")
    return await run.result(timeout=45)
```

Ожидаемый результат равен 11. Измените остаток на 8. При повторном чтении завершённого запуска вы получите 11. Для свежего замера используйте новый ключ запроса. При отсутствии ключа activity сообщит об ошибке, чтобы пропуск данных не превратился в нулевой остаток.

## 3. Ограничьте последствия сбоя

При ошибке соединения или таймауте activity запрашивает повтор чтения. Ограничьте ожидание ответа Redis и длительность попытки. Учтите повторы внутри драйвера. Если Redis остаётся недоступным, изучите ошибку попытки. До фиксации результата повторное чтение может вернуть другое значение.

Два воркера с тремя асинхронными исполнителями на каждом и четырьмя соединениями на пул могут открыть до 24 соединений с Redis. При [расчёте ёмкости](../deployment/scaling.md) учтите одновременную работу двух сборок. Для резервирования товара нужна отдельная атомарная операция с [защитой от дублей](../concepts/guarantees.md).
