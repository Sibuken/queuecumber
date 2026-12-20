# Проверка workflow перед развёртыванием

Проверяйте вычисления, решения workflow и запущенный сервис отдельно. Правильный результат вычисления ещё не гарантирует, что новая версия воспроизведёт старую историю.

Тест ниже проверяет решения workflow в памяти. Чтобы проверить транзакции, повторы и историю, которую записывает воркер, [напишите интеграционный тест с PostgreSQL](testing-postgres.md).

## Воспроизведите сохранённый результат

Сохраните код в `test_order.py`. Установите `pytest` рядом с SDK и выполните `python -m pytest -q test_order.py`. Тест должен пройти, хотя прямой вызов activity привёл бы к исключению.

```python
import asyncio

from queuecumber import App, activate

app = App("cloud")


@app.activity(name="orders.read.v1")
async def read(order: str) -> str:
    raise AssertionError("Unexpected provider call")


@app.workflow(name="orders.check.v1")
async def check(order: str) -> str:
    return await read(order)


def test_replay():
    history = [
        {"event": "WorkflowStarted", "input": "BOX-17"},
        {
            "event": "CommandRecorded",
            "handler": "orders.read.v1",
            "input": "BOX-17",
            "step_id": "s1",
        },
        {"event": "ActivitySucceeded", "value": "packed", "step_id": "s1"},
        {"event": "WorkflowSucceeded", "value": "packed"},
    ]
    result = asyncio.run(activate(check, "BOX-17", history, "test-run"))
    assert result == {"success": "packed"}
```

Измените аргумент внутри `check` на `read("BOX-18")`. Команда перестанет совпадать с записанной. Изучите `result["divergence"]`, чтобы найти расхождение. Верните исходный аргумент. Соберите обезличенные истории своих workflow и проверяйте на них изменения перед обновлением.

## Проверьте работу сервиса

В корне репозитория с Python 3.14 и Docker Compose выполните `make test-tutorial` для двойной отправки заказа. Затем проверьте [откат в одной базе](../integrations/sqlalchemy.md) и [доставку между базами](databases.md) во временных окружениях.

Для проверки повторов запустите `uv run --project examples --locked python -m examples.stack retry`. Ожидается `BOX-17 found on attempt 2`. Для реального поставщика используйте тестовую учётную запись с имитацией потери ответа после принятия запроса. После [сверки](recovery.md) должна остаться одна квитанция.

В CI запускайте проверку воспроизведения при изменениях обработчиков. Выделите интеграционным тестам отдельные базы и уникальные имена проектов Compose. До публикации образа проверьте [смену сборки](deploy.md) на незавершённых историях.

Чтобы проверить запрос на запуск и область доступа арендатора изолированно, [подмените бэкенд клиента в тесте](../backend/contract.md).
