# Saga для возврата платежа и снятия резерва

Склад зарезервировал товар, а платёж прошёл. Перевозчик явно отказал в доставке. Сначала верните платёж, затем снимите резерв. Каждый шаг выполняется отдельной транзакцией в системе, которая отвечает за операцию.

![После отказа в доставке возврат платежа предшествует снятию резерва](../../assets/flows/saga-ru.svg)

## Регистрируйте обратное действие после подтверждения операции

Эти обработчики имитируют квитанции строками. Реальному провайдеру передавайте стабильный ключ операции и предусмотрите проверку неизвестных исходов. Помечайте activity идемпотентной только при поддержке со стороны провайдера или если операцию безопасно повторить.

```python
from queuecumber import ActivityError, App, OnFailure, WorkflowContext

app = App("cloud")


@app.activity(name="shop.reserve.v1", idempotent=True)
async def reserve(order: str) -> str:
    return "hold-" + order


@app.activity(name="shop.charge.v1", idempotent=True)
async def charge(order: str) -> str:
    return "payment-" + order


@app.activity(name="shop.refund.v1", idempotent=True)
async def refund(payment: str) -> str:
    if payment == "payment-review":
        raise ActivityError("REFUND_REJECTED")
    return "refunded-" + payment


@app.activity(name="shop.release.v1", idempotent=True)
async def release(hold: str) -> str:
    return "released-" + hold


@app.activity(name="shop.ship.v1", idempotent=True)
async def ship(order: str) -> str:
    if order != "accepted":
        raise ActivityError("NO_ROUTE")
    return "shipped"


@app.workflow(name="shop.checkout.v1")
async def checkout(ctx: WorkflowContext, order: str) -> str:
    hold = await reserve(order)
    ctx.defer(release, hold)
    payment = await charge(order)
    ctx.defer(refund, payment, on_failure=OnFailure.STOP)
    return await ship(order)
```

| Вход | Что проверить |
| --- | --- |
| `accepted` | Успех. Неиспользованные компенсации снимаются. |
| `rejected` | Необработанная ошибка доставки запускает компенсации. Сначала возврат, затем снятие резерва. Итог запуска — ошибка. |
| `review` | Возврат отклонён. Событие `CompensationStopped` переводит запуск в `NEEDS_REVIEW` до снятия резерва. |

Используйте `OnFailure.CONTINUE`, только если можно продолжить после известной ошибки. Если вы перехватили отказ и хотите вернуть обычный результат, для отката предыдущих шагов сначала вызовите `await ctx.compensate()`. При потере ответа перевозчика сначала нужна [сверка](recovery.md).

## Возобновите остановленную компенсацию

Найдите шаг компенсации и текущую ревизию в [истории](inspect.md). Убедитесь, что провайдер ещё не вернул платёж, устраните причину и используйте клиент с соответствующими правами. Тестовый обработчик для `review` продолжит возвращать ошибку, пока вы не измените его поведение.

```python
async def resume_refund(client, run_id, step, revision, decision_id):
    return await client.resume(
        run_id,
        step=step,
        revision=revision,
        reason="Refund provider confirmed no transfer",
        decision=decision_id,
    )
```

Передайте новый UUID решения в виде строки и сохраните его вместе с подтверждением оператора. При потере ответа перечитайте историю перед следующим действием. `resume` повторяет остановленный шаг. Неизвестный результат внешней операции требует отдельной процедуры сверки.

Если во время разбора запуск отменили или истёк его срок, `resume` по-прежнему разрешает повторить этот шаг. Для повтора действует лимит времени одной попытки активности. Когда шаг выполнится успешно и завершатся оставшиеся дочерние запуски, родитель получит статус `CANCELLED` или `TIMED_OUT`. Сам процесс заново не запускается.
