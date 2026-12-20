# Доставка запросов на запуск между базами

API склада может сохранить заказ, даже если журнал недоступен. Приложение записывает запрос на запуск вместе с заказом. Процесс доставки (relay) передаёт запрос в журнал и записывает идентификатор запуска в базу приложения.

```text
API ──▶ orders + qc_starts ──▶ relay ──▶ journal ──▶ worker
                     ▲           │
                     └── run ID ─┘
```

Для одной базы, в том числе с [разными схемами](../guides/databases.md), используйте [общую транзакцию SQLAlchemy](../integrations/sqlalchemy.md). Установщик outbox отклоняет подключение к любой базе, где есть схема `queuecumber`.

## 1. Создайте таблицу в базе приложения

[Примените миграции журнала](migrations.md) с зарегистрированными обработчиками. В отдельной оболочке задайте `QUEUECUMBER_OUTBOX_DSN` для подключения к базе приложения с правами мигратора. Установите зависимости PostgreSQL и выполните команды.

```bash
queuecumber outbox migrate
queuecumber outbox status
```

Установщик через операции Alembic создаёт таблицу `qc_starts` и частичный индекс `qc_starts_due`. История миграций приложения остаётся без изменений. Можно также вызвать `python -m queuecumber.outbox migrate`. Чтобы проверить выбранную схему, выполните запрос от имени каждой роли, работающей с outbox.

```sql
SELECT current_database(), current_schema(), current_schemas(false);
SELECT n.nspname, c.relname
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE c.oid IN (to_regclass('qc_starts'), to_regclass('qc_starts_due'));
```

Мигратор, приложение и relay должны видеть по этим именам одни и те же объекты. При расхождениях проверьте `search_path`. Приложению нужны права `SELECT`, `INSERT` и `UPDATE` на таблицу. Процессу доставки нужны `SELECT` и `UPDATE`, а также право запускать workflow в журнале. Обеим ролям нужен доступ к схеме.

## 2. Сохраните заказ и запрос на запуск

Пример использует таблицы и обработчики [сервиса заказов на FastAPI](../integrations/fastapi.md). Передайте асинхронный движок базы приложения. Для каждого нового заказа нужен уникальный номер. Полный пример HTTP-обработчика также проверяет количество при повторной отправке.

```python
from sqlalchemy.ext.asyncio import AsyncSession

from examples.application import app
from examples.fastapi_sqlalchemy.storage import orders
from examples.fastapi_sqlalchemy.workflows import Parcel, fulfill
from queuecumber import Client
from queuecumber.outbox import enqueue


async def accept(engine, order_id: str, units: int) -> None:
    client = Client(app, "cloud", "shop", engine)
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(orders.insert().values(id=order_id, units=units))
        await enqueue(
            session,
            client,
            fulfill,
            Parcel(order_id, units),
            key=f"pack-{order_id}",
        )
```

Для `enqueue` нужны активная транзакция и непустой ключ. Функция использует клиент для проверки входных данных и подготовки запроса, затем записывает запрос через переданную сессию. При откате исчезнут обе записи. В примере клиент с движком базы приложения нужен только для подготовки запроса. Для чтения статуса и результата используйте [клиент журнала](client.md).

## 3. Запустите процесс доставки

Передайте relay два рабочих подключения. `QUEUECUMBER_OUTBOX_DSN` ведёт в базу приложения, `QUEUECUMBER_DSN` — в базу журнала. Запустите relay под управлением супервизора, который перезапустит его при потере соединения.

```bash
queuecumber outbox relay --watch
```

Без `--watch` команда обрабатывает один пакет до 32 заявок. В другом терминале выполните `queuecumber outbox status` с подключением только к базе приложения. При пустом outbox показатели `pending`, `review` и `lag_seconds` равны нулю.

## 4. Проверьте доставку

На тестовом стенде остановите relay и отправьте заказ. Убедитесь, что `pending` увеличился. Запустите relay и проверьте запись в базе заказов.

```sql
SELECT namespace, tenant, workflow, request_key, attempts, accepted, review, last_error
FROM qc_starts
WHERE namespace = 'cloud' AND tenant = 'shop'
  AND workflow = 'demo.order.v1' AND request_key = 'pack-BOX-17';
```

Значение `accepted`, отличное от NULL, содержит идентификатор запуска. Сам workflow ещё может выполняться. При временных ошибках интервал повторов увеличивается до 300 секунд. На доставку отводится 24 часа, а ключ запроса в журнале хранится 48 часов.

Если `review` равен true, сопоставьте пространство имён, арендатора, workflow и ключ запроса с `queuecumber.request_keys` в журнале. Relay может потерять соединение после фиксации запуска в журнале, но до сохранения идентификатора в базе заказов. Прежде чем создавать новый ключ, [сверьте исходную операцию](../guides/restore.md).
