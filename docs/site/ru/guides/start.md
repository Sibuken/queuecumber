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

## Рекомендуемая установка с двумя базами

В клиентской БД хранятся заказы и одна дополнительная таблица `qc_starts` с индексом. Для очереди, истории и таймеров выделите отдельную БД Queuecumber. Обе базы могут располагаться на одном сервере. Задайте [переменные окружения](../reference/configuration.md) для каждой роли отдельно.

1. В окружении мигратора Queuecumber задайте `QUEUECUMBER_APP` и `QUEUECUMBER_LISTEN_DSN` технической БД. Выполните `queuecumber db migrate`.
2. В окружении мигратора приложения задайте только `QUEUECUMBER_OUTBOX_DSN` клиентской БД. Выполните `queuecumber outbox migrate`. При установке из wheel можно использовать `python -m queuecumber.outbox migrate`.
3. Приложение и процесс доставки должны видеть одну таблицу `qc_starts` через свой `search_path`. Приложению нужны права SELECT, INSERT и UPDATE, доставке нужны SELECT и UPDATE. Воркерам не требуется подключение к клиентской БД для получения заданий.

В следующем фрагменте `session` записывает заказы, `order` — объект вашей модели, а `order.code` — стабильная строка. Метод `enqueue` использует клиент для подготовки запроса и пишет только через переданную сессию. При откате заявки на запуск в БД не останется.

```python
from queuecumber.outbox import enqueue

async with session.begin():
    session.add(order)
    await enqueue(session, client, pack, order.code, key=f"pack-{order.code}")
```

Для процесса доставки задайте `QUEUECUMBER_OUTBOX_DSN` клиентской БД и `QUEUECUMBER_DSN` технической БД. Передайте отдельные рабочие реквизиты. Запустите процесс под супервизором, который перезапустит его после ошибки подключения.

```sh
queuecumber outbox relay --watch
```

Без `--watch` команда обрабатывает один пакет до 32 заявок. В другом терминале выполните `queuecumber outbox status` с доступом к клиентской БД. Проверьте `pending`, `review` и `lag_seconds`. Срок доставки 24 часа, ключ получателя действует 48 часов. После подтверждения поле `accepted` содержит ID запуска. Если растёт `review`, [сверьте записи в обеих базах](restore.md) до новой отправки.

## Общая база для локального запуска

**Одна база.** Передайте `session=session` в `client.start` внутри действующей транзакции SQLAlchemy. При откате исчезнут и заказ, и намерение его обработать. Ждите результат только после фиксации транзакции.

## Выполните работу заново

Когда нужен новый запуск, используйте `client.rerun` с новым ключом и причиной. Сначала проверьте [последствия внешних действий](recovery.md).
