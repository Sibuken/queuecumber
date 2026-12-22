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

## Управление запуском и расписанием

| Вызов с await | Поведение и пример |
| --- | --- |
| `client.signal(run_id, value, *, signal_id)` | Возвращает порядковый номер записи. Для повторного [согласования](../guides/coordination.md) используйте тот же ID и значение того же типа. |
| `client.cancel(run_id, *, timeout=None)` | Логический признак принятия [запроса](../guides/cancellation.md). Тайм-аут в секундах ограничивает вызов. При потере ответа уточните статус. |
| `client.resume(run_id, *, step, revision, reason, decision)` | Логический результат повтора [остановленной компенсации](../guides/saga.md). Передайте актуальный шаг, ревизию и UUID решения. |
| `client.rerun(run_id, *, idempotency_key, reason, failed_only=False)` | Объект нового запуска. При `failed_only=True` клиент также проверяет доступ к каждому сбойному дочернему запуску [совместимой группы](../guides/coordination.md). |
| `client.schedule(name, workflow, value, **options)` | Логический результат операции в хранилище. Выберите один [режим расписания](../guides/scheduling.md). Ошибочные настройки могут вызвать `ValueError`. |
| `client.pause_schedule(name, paused=True)` | Логический результат операции в хранилище. Передайте `False`, чтобы возобновить будущие старты. |
