# Client и RunHandle

```text
Client(
    app, namespace, tenant_id, engine=None, *,
    backend=None, authorize=None, listen_dsn=None, listen=True
)
```

Выберите один асинхронный `engine` SQLAlchemy или [backend](../backend/client.md). При передаче обоих или отсутствии обоих возникает `TypeError`. Пока используются объекты RunHandle, держите пул открытым. Клиент работает в рамках одного пространства имён и одного клиента системы. Синхронная функция `authorize(namespace, tenant, action, target)` проверяет доступ. При ложном результате возникает `PermissionError`. Без неё вызывающая сторона считается доверенной.

При работе с PostgreSQL `result()` сразу читает журнал. Все ожидающие задачи одного бэкенда используют общее выделенное соединение `LISTEN`. Пока оно недоступно, задачи периодически читают журнал. Перед закрытием движка вызовите `await client.aclose()`, чтобы освободить соединение подписки.

Если пулер работает в режиме транзакций, передайте прямой `listen_dsn` для той же базы или укажите `listen=False`. При передаче движка задайте эти параметры в конструкторе `Client`, а при использовании `backend=Postgres(...)` — в конструкторе `Postgres`.

Если PgBouncer работает в режиме транзакций с `max_prepared_statements=0`, отключите автоматическую подготовку запросов в psycopg при создании движка через `create_async_engine(url, connect_args={"prepare_threshold": None})`.

## Отправка и повторное подключение

При запущенном [приложении для печати этикеток](../tutorial/first-workflow.md) передайте функции подключённый движок. Она вернёт `READY / BOX-17`.

```python
from examples.labels import app, pack
from queuecumber import Client


async def print_label(engine) -> str:
    client = Client(app, "cloud", "shop", engine)
    try:
        handle = await client.start(
            pack, "box-17", workflow_id="box-17", idempotency_key="pack-box-17"
        )
        recovered = await client.get_run(handle.run_id)
        return await recovered.result(timeout=30)
    finally:
        await client.aclose()
```

```text
await client.start(
    workflow, request, *, workflow_id=None, idempotency_key=None,
    session=None, request_ttl=None
)
```

Возвращает типизированный `RunHandle`. Workflow должен принадлежать этому приложению, а запрос соответствовать объявленному типу. При ошибке регистрации или типа возможен `TypeError`. Если после кодирования вход превышает 4 МиБ, возникает `ValueError`. Сохраните полученный `run_id`. Повторный запрос может вернуть прежний запуск.

- `workflow_id` связывает запуск с бизнес-объектом. `idempotency_key` идентифицирует запрос. Без явного ключа клиент создаёт новый при каждом вызове. `request_ttl` задаёт срок хранения в секундах. См. [выбор ключей](../guides/keys.md).
- Для [общей транзакции](../integrations/sqlalchemy.md) передайте `AsyncSession` в `session`. Зафиксируйте транзакцию до ожидания воркера.
- `client.start_request(workflow, request, *, workflow_id=None, idempotency_key=None, request_ttl=None)` синхронно проверяет доступ и возвращает словарь без записи в хранилище. См. [outbox](../backend/outbox.md).

## Чтение запуска

| Вызов с await | Результат |
| --- | --- |
| `client.get_run(run_id)` | Объект с типом результата из локального реестра. Сохраните регистрацию старых обработчиков. |
| `handle.status()` | Строка текущего состояния. См. [жизненный цикл](../concepts/lifecycle.md). |
| `handle.result(timeout=None)` | Ожидает успеха, окончательной ошибки или локального тайм-аута. При успехе возвращает декодированный результат. |
| `client.summary(run_id)` | Словарь с числом дочерних запусков по статусам. См. [обработку файлов](../recipes/files.md). |

При `FAILED`, `CANCELLED`, `TIMED_OUT` и `NON_DETERMINISTIC` метод `result()` вызывает `WorkflowFailed`. Ожидание запуска на проверке может длиться бессрочно. `TimeoutError` прекращает локальное ожидание. Сам запуск может продолжаться. При отсутствии запуска в PostgreSQL возможен `NoResultFound` из SQLAlchemy.

## Сигнал по workflow_id

Требуется [миграция журнала V13](../backend/migrations.md). При запуске укажите стабильный бизнес-идентификатор. Тогда обработчику вебхука достаточно знать этот адрес и идентификатор события у поставщика. В [примере со службой доставки](../examples/hello.md) клиент повторяет отправку после завершения workflow.

```python
from examples.hello.tracking import Delivered, track

address = "carrier/PKG-17"
handle = await client.start(track, "PKG-17", workflow_id=address)
seq = await client.signal_by_workflow_id(
    workflow_id=address,
    value=Delivered("Sam"),
    signal_id="event-401",
)
```

Чтобы закрепить событие за конкретным запуском, сохраните его идентификатор и передайте его при отправке. Ниже показан другой вариант первой отправки. При повторах сохраняйте исходный идентификатор запуска.

```python
current = await client.get_active_run(workflow_id=address)
if current is not None:
    seq = await client.signal_by_workflow_id(
        workflow_id=address,
        value=Delivered("Sam"),
        signal_id="event-401",
        expected_run_id=current.run_id,
    )
```

Оба метода учитывают namespace и tenant клиента. Функция авторизации получает действие `read` или `signal` и идентификатор конкретного запуска, в том числе при повторе. При отказе возникает `PermissionError`. Поиск возвращает `RunHandle` единственного открытого запуска или `None`. При проверке однозначности учитываются все запуски без даты завершения, включая ожидающие ручной проверки. Исключения импортируются из `queuecumber`.

| Исключение | Когда возникает |
| --- | --- |
| `ActiveRunNotFound` | У нового сигнала нет открытого получателя. Повторите отправку, если транзакция запуска или передача через outbox ещё не закончилась. |
| `AmbiguousActiveRun` | По адресу открыты несколько запусков. Оба метода возвращают ошибку. Указать один из них через `expected_run_id` нельзя. |
| `RunChanged` | Запуск сменился во время доставки или переданный идентификатор отличается от исходного либо текущего получателя. |
| `RunNotSignalable` | Запуск завершается, остановлен, ожидает ручной проверки или обнаружена недетерминированность. |
| `SignalConflict` | Для того же идентификатора события передано другое значение или другая схема. |

Метод возвращает порядковый номер принятого сигнала. Подтверждайте внешнее сообщение после успешного вызова. Воркер сможет обработать сигнал позже, даже если на момент фиксации ещё не дошёл до `wait_signal`. Если транзакция запуска ещё не зафиксирована, отправку потребуется повторить.

PostgreSQL проверяет квитанцию по ключу `(namespace, tenant, workflow_id, signal_id)` **до** поиска нового получателя. Идентичный повтор возвращает исходный номер даже после завершения или смены запуска. Очистка может удалить квитанцию, когда запуск закрыт и с момента приёма прошло `retention.receipt_ttl` (по умолчанию 90 дней). Срок должен покрывать весь период повторов брокера. После очистки событие может попасть в следующий запуск. При повторах используйте один и тот же метод. Прямой вызов `signal(run_id, ...)` устраняет дубли только внутри запуска.

При задержке **первой** доставки без `expected_run_id` получателем станет текущий запуск. Если ресурс используется повторно, включайте идентификатор операции в адрес, например `volume/123/operation/456`, или сохраняйте исходный идентификатор запуска при создании события. Оба случая можно проверить с работающим воркером в [примере двух последовательных расширений диска](../examples/volume-events.md).

Для [пакетного запуска](../guides/start.md) передайте в `start_many` список `workflow_ids` с идентификатором или `None` для каждого элемента в порядке входных данных. Ключи `idempotency_keys` задаются независимо. Для отдельной бизнес-базы [Outbox.enqueue](../backend/outbox.md) принимает `workflow_id`.

## Управление запуском и расписанием

| Вызов с await | Поведение и пример |
| --- | --- |
| `client.signal(run_id, value, *, signal_id)` | Возвращает порядковый номер записи. Для повторного [согласования](../guides/coordination.md) используйте тот же ID и значение того же типа. |
| `client.cancel(run_id, *, timeout=None)` | Логический признак принятия [запроса](../guides/cancellation.md). Тайм-аут в секундах ограничивает вызов. При потере ответа уточните статус. |
| `client.resume(run_id, *, step, revision, decision)` | Логический результат повтора [остановленной компенсации](../guides/saga.md). Передайте актуальный шаг, ревизию и UUID решения. |
| `client.rerun(run_id, *, idempotency_key, failed_only=False)` | Объект нового запуска. При `failed_only=True` клиент также проверяет доступ к каждому сбойному дочернему запуску [совместимой группы](../guides/coordination.md). |
| `client.schedule(name, workflow, value, **options)` | Логический результат операции в хранилище. Выберите один [режим расписания](../guides/scheduling.md). Ошибочные настройки могут вызвать `ValueError`. |
| `client.pause_schedule(name, paused=True)` | Логический результат операции в хранилище. Передайте `False`, чтобы возобновить будущие старты. |

Для управления подписками RabbitMQ используйте [client.subscriptions](subscriptions.md) с явной политикой доступа.
