# Python SDK

Импортируйте публичные имена из `queuecumber`. Queuecumber 0.9.1 поддерживает Python 3.14 и 3.15. Готовое приложение показано в [первом уроке](../tutorial/first-workflow.md).

[Client](client.md) · [Обработчики и контексты](handlers.md) · [HTTP API](http.md)

## Бэкенд клиента

Для постоянного хранения установите `queuecumber[postgres]`. Передайте асинхронный движок в `Client(app, "cloud", "shop", engine)` или укажите тот же бэкенд явно. Приложение управляет пулом и закрывает его при завершении работы.

```python
from queuecumber import Client
from queuecumber.postgres import Postgres

client = Client(app, "cloud", "shop", backend=Postgres(engine))
```

## Регистрация

| API | Назначение |
| --- | --- |
| `App("cloud")` | Общий реестр клиента, мигратора и исполнителей |
| `@app.workflow(name=...)` | Асинхронная функция с одним типизированным входом. Первым параметром можно добавить `WorkflowContext` |
| `@app.activity(name=...)` | Типизированная синхронная или асинхронная функция. Первым параметром можно добавить `ActivityContext` |
| `@app.lifespan(pool=...)` | Асинхронный генератор создаёт ресурсы процесса и освобождает их после последнего вызова |
| `app.schedule(name, handler, value, tenant=..., interval=...)` | Старт по расписанию. Выберите один параметр из `at`, `cron` и `interval` |

Задавайте явные стабильные имена обработчиков. При переименовании функции неявное имя может измениться. Указывайте типы входа и результата. Кодек проверяет точные типы скаляров, списки и поля dataclass.

## Клиент

Выберите один способ [подключения клиента](../backend/client.md) через `engine` или `backend=`. Для изолированных тестов используйте [контракт Backend](../backend/contract.md). Функция авторизации получает пространство, арендатора, действие и цель. Без неё предполагается, что вызывающему коду можно доверять.

| Вызов с await | Результат |
| --- | --- |
| `client.start(handler, value, idempotency_key=key)` | Объект `RunHandle` со стабильным `run_id` |
| `client.get_run(run_id)` | Объект существующего запуска в доступной области |
| `client.find_runs_by_key(key, workflows=names)` | Все сохранившиеся совпадения по указанным именам workflow |
| `client.get_run_keys(run_id)` | Сохранившиеся ключи запроса и их сроки действия |
| `client.get_run_details(run_id)` | Типизированный вход, текущее состояние и сохранённый результат без ожидания |
| `client.list_workflow_runs(workflow_id)` | Страница открытых и закрытых запусков по указанному адресу |
| `handle.status()` | Строка текущего состояния |
| `handle.result(timeout=30)` | Типизированный результат при успехе. При конечной ошибке возникает `WorkflowFailed` |
| `client.signal(run_id, value, signal_id=key)` | Номер записанного события сигнала |
| `client.cancel(run_id)` | Принят ли запрос отмены |
| `client.rerun(run_id, idempotency_key=key)` | Объект нового запуска |

## Какой срок отсчитывается

Все значения в таблице задаются в секундах.

| Параметр | Интервал |
| --- | --- |
| `queue_timeout` | От готовности задания до первой активации |
| `workflow_timeout` | От первой активации с учётом ожиданий и повторов |
| `attempt_timeout` | Одна попытка activity |
| `heartbeat_timeout` | Максимальная пауза между отчётами activity о прогрессе |
| `request_ttl` | Срок хранения ключа запроса клиента |
| `handle.result(timeout=...)` | Сколько этот клиент ждёт результата |

Внутри асинхронной activity используйте `await ctx.heartbeat()`, в синхронной — `ctx.heartbeat_sync()`. Продление аренды воркером и сообщение activity о прогрессе решают разные задачи.

О командах workflow читайте в разделе [Сигналы и дочерние запуски](../guides/coordination.md).

## Связанные руководства

[Пулы activity](../guides/pools.md) · [Lifespan и ресурсы](../integrations/redis.md) · [Расписания и пауза](../guides/scheduling.md) · [Тестирование](../guides/testing.md)
