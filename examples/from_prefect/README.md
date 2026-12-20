# Move a carrier quote from Prefect to Queuecumber

[Examples](../README.md) · [Примеры](../README.ru.md)

```sh
uv run --project examples --locked python -m examples.stack migrate
# GROUND / BOX-17
# GROUND / BOX-17
```

The launcher runs both implementations on local PostgreSQL databases. First read [job.py](job.py). The input, receipt and simulated read are shared. Compare [before.py](before.py) with [after.py](after.py).

| Prefect | Queuecumber |
| --- | --- |
| An async task calls the carrier. | An idempotent activity performs the same read. |
| A flow awaits the task. | A workflow receives WorkflowContext and awaits the activity. The worker registers both in [catalog.py](../catalog.py). |
| The caller awaits the flow. | The client starts a run with a stable request key. Save its ID to reconnect and retrieve the result. |

Keep clock reads, I/O and randomness inside activities so replay can use recorded results. The example disables Prefect caching and retries. A request key deduplicates starts within its retention window. It does not protect an external write repeated after a crash. Pass a stable operation ID to the external provider for that.

For a real cutover compare labels on read-only jobs, then route new orders to a single owner. Drain existing Prefect runs there. Keep their IDs for reconciliation and switch only new orders back if necessary. This exercise transfers code, without importing deployment settings, schedules or past histories. Never submit the same purchase to both systems.

## Перенос расчёта доставки

Команда выше запускает обе версии на локальных базах PostgreSQL. [Модель отправления и расчёт](job.py) остаются общими. В [Prefect](before.py) flow вызывает task. В [Queuecumber](after.py) workflow принимает WorkflowContext и вызывает activity. Оба обработчика загружаются через [каталог воркера](../catalog.py). Клиент передаёт стабильный ключ запроса и получает ID запуска. Сохраните ID, чтобы позже прочитать результат.

Оставьте ввод-вывод, часы и случайные значения внутри activity. Тогда при воспроизведении истории workflow использует записанный результат. В примере отключены кэш и повторы Prefect. Ключ запроса предотвращает повторный старт в пределах срока хранения. Для внешней записи передавайте поставщику отдельный постоянный ID операции на случай сбоя после записи.

Сначала сравните метки на операциях чтения. Затем переключите новые заказы на одного исполнителя, а начатые процессы завершите в Prefect. Сохраните их ID для сверки. При откате верните только новые заказы. Пример переносит код. Настройки развёртывания, расписания и историю потребуется разобрать отдельно. Не отправляйте одну покупку в обе системы.
