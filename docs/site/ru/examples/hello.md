# Первый workflow, повторы и согласование

Начните с `basic.py`. Он один раз вызывает `activate` с пустой историей. База данных и воркер не нужны. Выполните команду из корня репозитория и проверьте, что получили `READY / BOX-17`.

```bash
uv run --locked python -m examples.hello.basic
```

## Сравните workflow

{% list tabs %}

- basic.py

  {% code "/examples/hello/basic.py" lang="python" %}

- retry.py

  {% code "/examples/hello/retry.py" lang="python" %}

- approval.py

  {% code "/examples/hello/approval.py" lang="python" %}

- tracking.py

  {% code "/examples/hello/tracking.py" lang="python" %}

- webhook.py

  {% code "/examples/hello/webhook.py" lang="python" %}

{% endlist %}

Для следующих примеров [подготовьте Docker Compose](index.md). Каждая команда запускает собственный воркер и экземпляр PostgreSQL.

```bash
uv run --project examples --locked python -m examples.stack retry
uv run --project examples --locked python -m examples.stack approval
uv run --project examples --locked python -m examples.stack webhook
```

- **retry.py** вызывает `TemporaryFailure` при первой попытке. После второй вы увидите `BOX-17 found on attempt 2`.
- **approval.py** отправляет сигнал ожидающему запуску. Ожидаемый результат — `BOX-17 approved`. Чтобы проверить таймаут, уберите отправку сигнала и увеличьте таймаут клиента до 75 секунд. Через 60 секунд время ожидания workflow истечёт.
- **webhook.py** отправляет [типизированный сигнал по номеру посылки](../reference/client.md), затем повторяет его из нового клиента после завершения запуска. Вы увидите `PKG-17 signed by Sam`. Импортируйте `Delivered` из одного модуля в обоих процессах, поскольку имя модуля входит в идентификатор схемы.

## Сохраните результат в журнале

В [руководстве по первому workflow](../tutorial/first-workflow.md) этот код запускается с таймером. Отправьте заказ дважды и сравните идентификаторы запусков. Реквизиты доступа из Compose подходят только для локального примера.

{% list tabs %}

- labels.py

  {% code "/examples/labels.py" lang="python" %}

- labels.compose.yaml

  {% code "/examples/labels.compose.yaml" lang="yaml" %}

{% endlist %}

[Открыть вводные примеры на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/hello)
