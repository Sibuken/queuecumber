# Дождитесь согласования и обработайте партию

Добавьте обработчики в модуль с `app` и `pack` из [урока](../tutorial/first-workflow.md). Перед отправкой новых запросов зарегистрируйте обновлённый каталог. Для экспериментов возьмите чистую учебную базу.

## Дождитесь внешнего решения

```python
@app.workflow(name="orders.approve.v1", signals=(str,))
async def approve(ctx: WorkflowContext, order: str) -> str:
    decision = await ctx.wait_signal(str, timeout=3600)
    if decision != "approved":
        return "held"
    return await pack(order)
```

Запустите `approve` вместо `pack`. Получив объект запуска, отправьте решение из процесса с нужными правами через `await client.signal(handle.run_id, "approved", signal_id="decision-17")`. Если потерялся ответ, повторите сигнал с тем же `decision-17` и тем же значением. Сигнал, пришедший раньше начала ожидания, сохраняется. При истечении времени ожидания workflow получает `TimeoutError`.

## Обработайте несколько заказов

```python
@app.workflow(name="orders.batch.v1")
async def batch(ctx: WorkflowContext, orders: list[str]) -> int:
    rows = await ctx.gather(*(pack(order) for order in orders), concurrency=4)
    count = 0
    for row in rows:
        if row.error is None:
            count += 1
    return count
```

У каждого заказа будет собственный запуск и история. Одновременно в этой партии могут выполняться до четырёх ветвей. Порядок результатов совпадает с порядком входных данных, даже если последний заказ завершился первым.

Родитель возвращает количество успешных заказов. Поэтому успешный родитель может содержать неудачные дочерние запуски. Откройте его в панели и проверьте позиции с ошибками перед повтором с `failed_only=True`. Этот режим требует, чтобы входной список родителя по порядку совпадал со входами детей.

Подробнее об объектах запуска, отмене и таймаутах читайте в [справочнике SDK](../reference/python.md).
