# Упаковка заказа с FastAPI и SQLAlchemy

В коробку помещается десять товаров. Отправьте заказ `BOX-17` на одиннадцать товаров. Склад должен подготовить две коробки, даже если покупатель отправит заказ дважды.

```bash
uv run --project examples --locked python -m examples.stack orders
```

Откройте ссылку на Swagger из терминала. Выполните `POST /orders` с телом ниже. Повторяйте `GET /orders/BOX-17`, пока значение `boxes` не станет равным `2`.

```json
{"order_id":"BOX-17","units":11}
```

Повторите POST. Адрес для проверки заказа останется прежним. Измените `units` на `12` для того же идентификатора и проверьте, что получили HTTP 409. Остановите пример сочетанием Ctrl+C.

## Проследите запись заказа

В `api.py` найдите запись заказа и запроса в [outbox](../backend/outbox.md) в одной транзакции. [Процесс доставки](stack.md) передаёт запрос на запуск в другую базу. В `workflows.py` посмотрите, как обработчик реагирует на повторную запись упаковочного листа. Проверьте первичный ключ в `storage.py`.

{% list tabs %}

- api.py

  {% code "/examples/fastapi_sqlalchemy/api.py" lang="python" %}

- workflows.py

  {% code "/examples/fastapi_sqlalchemy/workflows.py" lang="python" %}

- storage.py

  {% code "/examples/fastapi_sqlalchemy/storage.py" lang="python" %}

{% endlist %}

[Пошаговое руководство по HTTP-запросам](../integrations/fastapi.md) · [Исходники на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/fastapi_sqlalchemy)
