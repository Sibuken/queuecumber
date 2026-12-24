# Доставка запросов на запуск между базами

API склада может сохранить заказ, даже если журнал недоступен. Приложение записывает запрос на запуск вместе с заказом. Процесс доставки (relay) передаёт запрос в журнал и записывает идентификатор запуска в базу приложения.

![После приёма запроса журналом ретранслятор сохраняет ID запуска](../../assets/flows/outbox-ru.svg)

Для одной базы, в том числе с [разными схемами](../guides/databases.md), используйте [общую транзакцию SQLAlchemy](../integrations/sqlalchemy.md). Установщик outbox отклоняет подключение к любой базе, где есть схема `queuecumber`.

## 1. Создайте таблицу в базе приложения

[Примените миграции журнала](migrations.md) с зарегистрированными обработчиками. В отдельной оболочке задайте `QUEUECUMBER_OUTBOX_DSN` для подключения к базе приложения с правами мигратора. Обе команды выполняет бинарник Rust.

```bash
queuecumber outbox migrate
queuecumber outbox status
```

Установщик на Rust создаёт таблицу `qc_starts` и частичный индекс `qc_starts_due`. История миграций приложения остаётся без изменений. Чтобы проверить выбранную схему, выполните запрос от имени каждой роли, работающей с outbox.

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
from queuecumber.outbox import Outbox

outbox = Outbox(app, "cloud", "shop")


async def accept(engine, order_id: str, units: int) -> None:
    async with AsyncSession(engine) as session, session.begin():
        await session.execute(orders.insert().values(id=order_id, units=units))
        await outbox.enqueue(
            session,
            fulfill,
            Parcel(order_id, units),
            key=f"pack-{order_id}",
            workflow_id=f"order/{order_id}",
        )
```

Для `Outbox` достаточно реестра, пространства имён и арендатора. API может работать без доступа к журналу. Метод `enqueue` проверяет входные данные, права и непустой ключ, записывает запрос через активную сессию и возвращает `OutboxStart`. При откате исчезают обе записи. Повтор с теми же данными вернёт исходную запись. Если под тем же ключом передать другие данные, метод вызовет `ValueError`.

Для одного заказа вызовите `await outbox.get(session, fulfill, key=f"pack-{order_id}")`. Метод заново прочитает запись о доставке или вернёт `None`, если запроса нет. Когда relay заполнит `accepted`, результат workflow можно получить через [клиент журнала](client.md).

### Как проверить доставку через SQLAlchemy

Используйте `OutboxStart` в сессии приложения. У модели собственная коллекция метаданных. Таблицу и индекс создаёт установщик из предыдущего шага. Добавлять миграцию в приложение не нужно. Если автогенерация Alembic проверяет все таблицы, исключите `qc_starts` из её области видимости, чтобы она не предложила удалить таблицу.

Для поиска одного запроса укажите все четыре поля ключа. Значения ниже соответствуют примеру с заказом.

```python
from sqlalchemy import select

from queuecumber.outbox import OutboxStart


async def delivery_status(session, order_id: str):
    query = select(
        OutboxStart.accepted, OutboxStart.review, OutboxStart.attempts
    ).where(
        OutboxStart.namespace == "cloud",
        OutboxStart.tenant == "shop",
        OutboxStart.workflow == "demo.order.v1",
        OutboxStart.request_key == f"pack-{order_id}",
    )
    return (await session.execute(query)).one_or_none()
```

Если строки нет, запрос не найден. В поле `accepted` после доставки хранится идентификатор запуска. Пока оно пусто, флаг `review` отличает запрос, требующий проверки, от запроса в очереди. Для записи используйте `enqueue`. Состояние доставки обновляет relay.

## 3. Запустите процесс доставки

Передайте relay два рабочих подключения. `QUEUECUMBER_OUTBOX_DSN` ведёт в базу приложения, `QUEUECUMBER_DSN` — в базу журнала. Запустите relay под управлением супервизора, который перезапустит его при потере соединения.

```bash
queuecumber outbox relay --watch
```

Без `--watch` команда обрабатывает один пакет до 32 заявок. В другом терминале выполните `queuecumber outbox status` с подключением только к базе приложения. При пустом outbox показатели `pending`, `review` и `lag_seconds` равны нулю.

По умолчанию relay на Rust доставляет заявки по одной. При `QUEUECUMBER_RELAY_CONCURRENCY=4` он обрабатывает до четырёх заявок одновременно. Предусмотрите до четырёх подключений к каждой базе на процесс. При параллельной доставке порядок завершения может измениться. До обращения к журналу relay завершает транзакцию в базе приложения. Если подтверждение потеряется, после окончания аренды relay повторит запрос с тем же ключом.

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
