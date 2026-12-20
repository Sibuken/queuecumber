# Подготовка группы виртуальных машин

Создайте дочерний workflow для каждой машины. Перед запросом машины сохраните идентификатор резерва у провайдера. При явном отказе освободите только этот резерв. Пример имитирует провайдера и намеренно отклоняет `db`.

```python
from queuecumber import ActivityError, App, WorkflowContext

app = App("cloud")


@app.activity(name="vm.reserve.v1", idempotent=True)
async def reserve(name: str) -> str:
    return "slot-" + name


@app.activity(name="vm.release.v1", idempotent=True)
async def release(slot: str) -> str:
    return slot


@app.activity(name="vm.create.v1")
async def create(slot: str) -> str:
    if slot == "slot-db":
        raise ActivityError("CAPACITY")
    return "vm-" + slot


@app.workflow(name="vm.one.v1")
async def machine(ctx: WorkflowContext, name: str) -> str:
    slot = await reserve(name)
    ctx.defer(release, slot)
    return await create(slot)


@app.workflow(name="vm.fleet.v1")
async def fleet(ctx: WorkflowContext, names: list[str]) -> list[str]:
    rows = await ctx.gather(*(machine(name) for name in names), concurrency=2)
    return [row.result if row.error is None else "failed" for row in rows]
```

Сохраните код в `fleet.py`. [Зарегистрируйте обработчики и запустите воркер](../tutorial/first-workflow.md) с `QUEUECUMBER_APP=fleet:app`. Клиентом этого приложения запустите `fleet` с `["web", "db", "cache"]`. Ожидается `["vm-slot-web", "failed", "vm-slot-cache"]`. В истории второго дочернего запуска найдите `vm.release.v1` с `slot-db`. Успех родителя означает готовность списка. Перед переключением трафика проверьте каждый элемент.

## Подключение провайдера

1. Учитывайте проект при выборе имени. Если провайдер поддерживает ключ операции, передавайте `ctx.effect_id` из activity. Сохраняйте фактический ID из ответа.
2. При разрыве соединения во время создания [сверьте результат](../guides/recovery.md) перед освобождением резерва. Его уже может занимать работающая машина.
3. Если следующие шаги могут завершиться ошибкой, после подтверждения создания зарегистрируйте удаление по ID машины. Проверяйте готовность в отдельной activity без побочных эффектов. Между проверками вызывайте `await ctx.sleep(seconds=10)` и ограничьте число попыток. [Компенсации](../guides/saga.md) выполняются в обратном порядке.

Другие варианты отказов показаны в [примерах пакетной обработки](../examples/coordination.md).
