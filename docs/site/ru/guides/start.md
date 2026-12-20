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

## Выберите границу транзакции

**Одна база.** Передайте `session=session` в `client.start` внутри действующей транзакции SQLAlchemy. При откате исчезнут и заказ, и намерение его обработать. Ждите результат только после фиксации транзакции.

**Две базы.** Примените `deploy/application.sql` в базе заказов. В этом фрагменте `session` записывает заказы, `order` — объект вашей модели, а `order.code` — стабильная строка.

```python
from queuecumber.outbox import enqueue

async with session.begin():
    session.add(order)
    await enqueue(session, client, pack, order.code, key=f"pack-{order.code}")
```

Запускайте `queuecumber.outbox.relay(source, target)` отдельно с двумя свободными соединениями psycopg в режиме autocommit. В пакете по умолчанию до 32 записей. Источник повторяет доставку до 24 часов, ключ получателя действует 48 часов. Следите за `metrics(source)`. Если растёт `review`, сверьте ключ и ID запуска в обеих базах перед новой отправкой.

## Выполните работу заново

Когда нужен новый запуск, используйте `client.rerun` с новым ключом и причиной. Сначала проверьте [последствия внешних действий](recovery.md).
