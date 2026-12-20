# Запишите заказ и запуск одной транзакцией

Если заказ и журнал находятся в одной базе PostgreSQL, можно сохранить заказ и создать запуск одной транзакцией. Для разных баз используйте [outbox](../backend/outbox.md).

## Используйте одну AsyncSession

[Бэкенд PostgreSQL](../backend/client.md) выполняет команду запуска через переданную `AsyncSession`. Транзакцию фиксирует или откатывает вызывающий код. Без `session=` бэкенд откроет собственную транзакцию через движок. Привяжите сессию к той же базе, в которой находится журнал.

Возьмите обработчики из [урока про этикетки](../tutorial/first-workflow.md). В той же базе создайте таблицу миграцией приложения.

```sql
CREATE TABLE public.orders (
    id text PRIMARY KEY,
    units integer NOT NULL CHECK (units > 0)
);
```

Функция принимает асинхронный движок SQLAlchemy с адресом `postgresql+psycopg://`. Выдайте приложению права на заказы и нужные операции с журналом.

```python
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from examples.labels import app, pack
from queuecumber import Client


async def place(engine, order_id: str, units: int) -> str:
    client = Client(app, "cloud", "shop", engine)
    params = {"id": order_id, "units": units}
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(
            text(
                "INSERT INTO public.orders (id, units) VALUES (:id, :units) "
                "ON CONFLICT (id) DO NOTHING"
            ),
            params,
        )
        saved = await session.scalar(
            text("SELECT units FROM public.orders WHERE id = :id FOR UPDATE"),
            {"id": order_id},
        )
        if saved != units:
            raise ValueError("Conflicting quantity")
        handle = await client.start(
            pack, order_id, session=session, idempotency_key=f"pack-{order_id}"
        )
    return handle.run_id
```

К моменту возврата идентификатора транзакция уже завершилась. Исключение в `client.start` откатит вставку. Если вызвать `handle.result()` внутри транзакции, воркер будет ждать её фиксации.

## Проверьте границы транзакции

1. Дважды вызовите `await place(engine, "BOX-17", 11)`. В пределах срока хранения ключа оба вызова должны вернуть один идентификатор.
2. Передайте 12 единиц с тем же номером заказа. Преобразуйте `ValueError` в HTTP-ответ о конфликте. В базе останется 11 единиц.
3. Для нового заказа вызовите исключение сразу после `client.start` внутри транзакции. Через другое соединение проверьте, что в базу не попали ни заказ, ни ключ запроса.

Создайте один движок на процесс приложения и отдельную сессию на транзакцию. Закрывайте движок при остановке приложения. Если заказы лежат в отдельной схеме, укажите `shop.orders` в обоих запросах. Для двух баз используйте [пример с FastAPI](fastapi.md) и возвращайте ссылку на статус до появления идентификатора запуска.
