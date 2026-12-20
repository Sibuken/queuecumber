# Тестирование клиента с подменой бэкенда

Чтобы проверить, какой workflow запускает HTTP-обработчик и к какому арендатору относится запрос, подмените бэкенд в тесте. Интерфейс `Backend` охватывает команды клиента и чтение результатов. Для проверки границ транзакций, аренды и восстановления используйте настоящий [журнал PostgreSQL](migrations.md) и воркер.

## Проверьте запрос и область доступа

Сохраните код в `test_client.py`. Установите `pytest` рядом с базовым SDK и выполните `python -m pytest -q test_client.py`. Тест перехватывает команду запуска и проверяет, что клиент запрашивает статус в том же пространстве имён и у того же арендатора.

```python
import asyncio
from unittest.mock import create_autospec

from queuecumber import App, Client
from queuecumber.backends import Backend, RunKey

app = App("cloud")


@app.workflow(name="orders.check.v1")
async def check(order: str) -> str:
    return order


def test_order_scope():
    backend = create_autospec(Backend, instance=True)
    backend.execute.return_value = "run-17"
    backend.result.return_value = ("SUCCEEDED", "BOX-17")
    client = Client(app, "cloud", "shop", backend=backend)

    async def submit():
        run = await client.start(check, "BOX-17", idempotency_key="order-17")
        assert await run.status() == "SUCCEEDED"

    asyncio.run(submit())
    operation, request = backend.execute.await_args.args
    assert operation == "start"
    assert request["workflow"] == check.name
    assert request["key"] == "order-17"
    backend.result.assert_awaited_once_with(RunKey("cloud", "shop", "run-17"))
```

Идентификатор и статус возвращает тестовый объект. Тело workflow не выполняется. Для проверки решений по записанной истории используйте [тест воспроизведения](../guides/testing.md).

## Контракт Backend

Для переиспользуемого тестового бэкенда реализуйте следующие асинхронные методы. `RunKey` содержит `namespace`, `tenant` и `run_id`. При каждом чтении данных запуска учитывайте все три поля.

| Метод | Назначение |
| --- | --- |
| `execute(operation, request, *, session=None)` | Применить одну команду атомарно. Присоединиться к переданной транзакции или явно отклонить её. |
| `workflow(key)` | Вернуть имя зарегистрированного workflow для `client.get_run`. |
| `result(key)` | Вернуть состояние и сериализованный результат для `status()` и `result()`. |
| `child_summary(key)` | Подсчитать дочерние запуски по состояниям. |
| `failed_children(key)` | Вернуть идентификаторы дочерних запусков с ошибкой или таймаутом, чтобы клиент проверил права на перезапуск. |

Текущая реализация доступна через `client.backend`. Свойство `client.engine` доступно только у реализаций, которые предоставляют движок. Подмена бэкенда клиента не меняет протокол хранения воркера.
