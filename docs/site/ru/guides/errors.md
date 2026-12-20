# Обработка ошибок без повторной записи

Склад может отклонить неверный артикул, сообщить о временной ошибке или потерять соединение после приёма заказа. Классифицируйте ошибку в activity, которая понимает ответ склада.

| Исход activity | Что запишет Queuecumber | Действие |
| --- | --- | --- |
| `ActivityError("INVALID_SKU")` | Известная ошибка с кодом приложения | Перехватите `ActivityError` в workflow или позвольте запуску завершиться ошибкой. |
| `TemporaryFailure` | Временная ошибка `TEMPORARY` | Разрешайте повтор, только когда вызов безопасно повторить. |
| `UnknownEffect` или другое неклассифицированное исключение | Неизвестный результат | Нужен ключ провайдера для безопасного повтора, обработчик сверки или проверка оператором. |
| `EffectAbsent` при сверке | Подтверждено отсутствие исходной операции | Возможна новая попытка в пределах лимита. Вне сверки это исключение означает неизвестный исход. |

## Задайте предел повторов

Локальный пример имитирует один неудачный запрос чтения. Запускайте его с воркером. Если у вас уже есть `app`, используйте существующий реестр.

```python
from queuecumber import ActivityError, App, RetryPolicy, TemporaryFailure
from queuecumber.diagnostics import attempt_number

app = App("cloud")


@app.activity(
    name="stock.read.v1",
    idempotent=True,
    retry=RetryPolicy(
        max_attempts=4,
        initial_delay_ms=250,
        multiplier=2,
        max_delay_ms=800,
        jitter="full",
    ),
)
async def read_stock(sku: str) -> int:
    if not sku:
        raise ActivityError("INVALID_SKU")
    if attempt_number() == 1:
        raise TemporaryFailure()
    return 12


@app.workflow(name="stock.check.v1")
async def check(sku: str) -> str:
    try:
        quantity = await read_stock(sku)
    except ActivityError as error:
        if error.code == "INVALID_SKU":
            return "correct the SKU"
        raise
    return str(quantity)
```

Четыре попытки дают три паузы. Верхние границы составляют 250, 500 и 800 мс. При `jitter="full"` задержка выбирается от нуля до соответствующей границы, при `"none"` равна ей. Общий срок workflow может закончиться раньше. По умолчанию `RetryPolicy()` разрешает одну попытку.

## Проверьте исход на нужном уровне

При воспроизведении ошибка activity вызывает `ActivityError` с полем `.code`. Необработанное исключение в коде workflow приводит к ошибке запуска. Клиент получает `WorkflowFailed` для закрытого неуспешного запуска. Таймаут клиента `TimeoutError` завершает ожидание. Прочитайте [состояние](../concepts/lifecycle.md) по исходному ID. При потере ответа после небезопасной записи проверьте [квитанцию провайдера](recovery.md) до решения о повторе.
