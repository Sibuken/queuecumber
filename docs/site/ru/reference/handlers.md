# Регистрация и контексты выполнения

`App(name)` создаёт реестр. Каждый декоратор возвращает `Handler`. Укажите тип единственного входного аргумента и тип результата. Для получения контекста добавьте его перед входным аргументом. Синхронный workflow или неверное число параметров вызывают `TypeError`. Повторное имя и несовместимый пул activity вызывают `ValueError`. Имена типов должны быть доступны при выполнении для чтения аннотаций.

```python
from queuecumber import ActivityContext, App, WorkflowContext

app = App("cloud")
app.rate_policy("catalog", rate=5, burst=2)


@app.activity(name="catalog.read", idempotent=True)
async def read(ctx: ActivityContext, sku: str) -> str:
    async with ctx.rate_limit("catalog", key="main"):
        await ctx.heartbeat()
        return sku.upper()


@app.workflow(name="catalog.lookup", workflow_timeout=60)
async def lookup(ctx: WorkflowContext, sku: str) -> str:
    await ctx.sleep(seconds=1)
    return await read(sku)
```

## Аргументы декораторов

```text
app.workflow(fn=None, *, name=None, queue="default", version="1",
    priority="normal", fairness_key=None, concurrency_key=None,
    concurrency_limit=None, limit_name=None, lock_key=None,
    lock_mode="REJECT", signals=(), deduplication_key=None,
    queue_timeout=None, workflow_timeout=None)

app.activity(fn=None, *, name=None, queue="default", version="1",
    priority="normal", fairness_key=None, rate_policy=None,
    rate_key=None, pool=None, idempotent=False, retry=RetryPolicy(),
    reconcile=None, attempt_timeout=None, heartbeat_timeout=None)
```

- По умолчанию `name` берётся из полного имени функции. Задавайте стабильные имена явно. `queue`, `version`, `priority` и `fairness_key` задают [маршрутизацию](../guides/admission.md). Для распределения работы, параллелизма, блокировок и частоты выбирайте сам аргумент или путь к его открытому полю.
- Передайте `concurrency_key` вместе с целым положительным `concurrency_limit`. Общую квоту задаёт `limit_name`. При конфликте по `lock_key` режим `WAIT` ставит запрос в очередь, `REJECT` отклоняет его. `deduplication_key` позволяет [присоединиться к открытому запуску](../guides/keys.md). `signals` перечисляет допустимые типы сигналов.
- Задавайте [тайм-ауты](python.md) в секундах. При `pool=None` асинхронная функция получает `async_io`, синхронная — `isolated`. Для синхронных сетевых клиентов используйте `blocking_io`. См. [режимы выполнения](../guides/pools.md).
- `app.rate_policy(name, *, rate, burst=1)` регистрирует положительную частоту и целочисленный размер всплеска. Для [лимита на activity](../recipes/sync.md) укажите `rate_policy` и `rate_key` или запрашивайте разрешения по одному, как в примере. Первый запрос с тем же ключом и политикой может использовать разрешение, полученное при запуске.
- `RetryPolicy(max_attempts=1, initial_delay_ms=500, multiplier=2, max_delay_ms=5000, jitter="none")` учитывает первую попытку. `jitter` принимает `none` или `full`. Неверные значения вызывают `ValueError`. Задавайте `idempotent` только для безопасных повторов. `reconcile` регистрирует проверку у провайдера. См. [типы ошибок](../guides/errors.md).

## WorkflowContext

| Вызов | Результат |
| --- | --- |
| `await ctx.now()` | Записанное значение `datetime`, которое повторно используется при воспроизведении |
| `await ctx.sleep(seconds=5)` | Устойчивый к перезапуску таймер, возвращает `None` |
| `await ctx.wait_signal(schema, timeout=None)` | Типизированный [сигнал](../guides/coordination.md) или `TimeoutError` |
| `child = await ctx.spawn(lookup("a"))` | Запускает `ChildCall` и возвращает `ChildHandle` с `run_id`. Вызов `await child.result()` возвращает результат или вызывает `WorkflowFailed`. |
| `await ctx.gather(*calls, concurrency=None)` | Список `Outcome` в порядке аргументов с полями `run_id`, `result` и `error`. Сначала проверьте `error`. См. [виртуальные машины](../recipes/vms.md). |
| `ctx.defer(handler, value, on_failure=OnFailure.STOP)` | Синхронно регистрирует [компенсацию](../guides/saga.md). `OnFailure.CONTINUE` позволяет продолжить очистку после сбоя. |
| `await ctx.compensate()` | Запрашивает компенсации в обратном порядке, при успехе возвращает `None` |

## ActivityContext

Для поиска связанных записей логируйте `run_id`, `step_id` и `attempt_id`. В качестве ключа идемпотентности провайдера используйте `effect_id`. `deadline` выражен в миллисекундах Unix. Проверяйте `cancel_requested` между прерываемыми операциями. Сообщайте о прогрессе через `await ctx.heartbeat()` или `ctx.heartbeat_sync()`.

Используйте `async with ctx.rate_limit(policy, key=...)` либо `with ctx.rate_limit_sync(policy, key=...)`. При отсутствии канала разрешений или синхронном запросе в цикле событий исполнителя возникает `RuntimeError`.

`@app.lifespan(pool=...)` регистрирует асинхронный генератор для одного пула activity. В `ctx.resources` находится `None`, один ресурс либо кортеж в порядке регистрации. В тестах используйте `async with app.resources(pool) as resources`. См. [пул соединений Redis](../integrations/redis.md).

## Расписания, проверка и тестирование

- `app.schedule(name, handler, value, tenant="default", **options)` регистрирует [расписание](../guides/scheduling.md) и возвращает `None`. `schedule_definition(name, handler, value, tenant=..., namespace="cloud", **options)` формирует словарь. Выберите один из `at`, `interval` и `cron`. Дополнительные параметры — `start`, `zone="UTC"`, `misfire="COALESCE"`, `catch_up=1` и `overlap="LATEST"`.
- `selector(lambda x: x.account)` возвращает `["account"]`. `route("default", "1", "normal", None)` возвращает пустой словарь переопределений. Неверные пути и маршруты вызывают `ValueError`.
- `typed(schema, value, decode=False)` проверяет точные типы и вызывает `TypeError` при несовпадении. `decode=True` позволяет собрать dataclass из словаря. `encode(value)` возвращает байты JSON в UTF-8. `schema_id(t)` возвращает [идентификатор схемы](../guides/evolution.md).
- `await handler.invoke(ctx, value)` вызывает функцию напрямую. `deterministic(fn)` проверяет ограничения workflow. `await activate(handler, value, history, run_id)` возвращает словарь решения с `command`, `waiting`, `success`, `failure` или `divergence`. Оставьте обработку `Suspend` и `Diverged` среде выполнения. См. [модульные тесты](../guides/testing.md).
