# Безопасный запуск

Сервис принял заказ, но клиент потерял ответ. Сначала определите, возвращаетесь ли вы к исходному запросу или хотите выполнить работу заново.

## Найдите исходный запуск

Выберите стабильный ключ до первой отправки. При повторе сохраните пространство, арендатора, workflow, ключ и входные данные. Если данные изменились, запрос с тем же ключом будет отклонён. Пример использует обработчики из [урока](../tutorial/first-workflow.md) и URL SQLAlchemy с префиксом `postgresql+psycopg://`.

```python
from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client


async def submit(url: str, order: str) -> str:
    engine = create_async_engine(url)
    try:
        client = Client(app, "cloud", "shop", engine)
        handle = await client.start(pack, order, idempotency_key=f"pack-{order}")
        return handle.run_id
    finally:
        await engine.dispose()
```

Сохраните полученный ID. С настроенным клиентом вызов `handle = await client.get_run(run_id)` возвращает объект запуска. Узнать состояние можно через `await handle.status()`. Если истекло время ожидания `handle.result(timeout=30)`, workflow по-прежнему может завершиться.

## Запустите несколько независимых заказов

Используйте `start_many`, если каждому заказу нужны отдельная история, повторы и возможность отмены. Клиент PostgreSQL отправляет группу одним SQL-запросом. В примере используются клиент и workflow из предыдущего раздела.

```python
orders = ["BOX-17", "BOX-18"]
handles = await client.start_many(
    pack,
    orders,
    idempotency_keys=[f"pack-{order}" for order in orders],
)
for order, handle in zip(orders, handles, strict=True):
    print(order, handle.run_id)
```

Порядок результатов совпадает с порядком заказов. При конфликте ключа PostgreSQL откатит все новые запуски группы. Повтор идентичного запроса вернёт исходный ID. Чтобы добавить запуски в общую транзакцию, передайте `session=session`. Пользуйтесь результатами после коммита. Большой импорт разбейте на группы и сохраняйте ключи при повторах.

## Две базы данных

Если заказы и история workflow находятся в разных базах, используйте [транзакционный outbox](../backend/outbox.md). Импортируйте `from queuecumber.outbox import Outbox` и создайте `outbox = Outbox(app, "cloud", "shop")`. Запишите заказ и вызовите `await outbox.enqueue(session, pack, order.code, key=f"pack-{order.code}")` в одной транзакции базы заказов. После фиксации верните номер заказа. Когда relay доставит запрос, идентификатор запуска появится в `qc_starts.accepted`.

При потере ответа найдите заказ и строку outbox по исходному ключу. Ожидающий запрос ещё может быть доставлен. Если заявка требует ручной проверки, [сверьте обе базы](restore.md) перед повторной отправкой.

## Общая база данных

Передайте `session=session` в `client.start` внутри действующей транзакции SQLAlchemy. При откате исчезнут и заказ, и намерение его обработать. Ждите результат только после фиксации транзакции.

[Сравните варианты размещения](databases.md) или [проверьте транзакцию SQLAlchemy](../integrations/sqlalchemy.md).

## Выполните работу заново

Когда нужен новый запуск, используйте `client.rerun` с новым ключом и причиной. Сначала проверьте [последствия внешних действий](recovery.md).
