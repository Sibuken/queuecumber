# Примеры Queuecumber

[English](README.md)

Выполняйте команды из корня репозитория. Для [первого workflow](hello/basic.py) достаточно Python 3.14, uv и SDK.

```sh
uv run --locked python -m examples.hello.basic
# READY / BOX-17
```

Вызов `activate` передаёт workflow пустую историю. Для этого примера не нужны PostgreSQL и воркер. Запуск не сохраняется, activity не исполняются.

## Выберите сценарий

Дальше нужен Docker Compose v2 на Linux или macOS. При первом запуске собирается Rust-воркер. [Скрипт запуска](stack.py) создаёт отдельный проект Compose с временными БД PostgreSQL 15, открывает порты на localhost и удаляет стенд при выходе. Логи остаются в указанном при запуске каталоге внутри `reports/`.

```sh
uv sync --project examples --locked
examples/.venv/bin/python -m examples.stack retry
examples/.venv/bin/python -m examples.stack approval
examples/.venv/bin/python -m examples.stack orders
```

| Пример | Что происходит |
| --- | --- |
| [Повтор](hello/retry.py) | Первое чтение вызывает TemporaryFailure. Второе возвращает `BOX-17 found on attempt 2`. |
| [Согласование](hello/approval.py) | Менеджер передаёт сигнал с постоянным ID. Чтобы увидеть истечение срока, уберите отправку сигнала и увеличьте таймаут клиента до 75 секунд. |
| [FastAPI и SQLAlchemy](fastapi_sqlalchemy/api.py) | Заказ и запрос на запуск workflow записываются в одной транзакции. |
| [Переход с Prefect](from_prefect/README.md) | Две версии процесса используют одни типы данных и одну функцию расчёта доставки. |
| [Сравнение скорости](benchmark/README.md) | Измеряем задержки FastAPI, Prefect и Queuecumber через HTTP. |
| [Результаты и выбор системы](benchmark/comparison.ru.md) | Замеры и сравнение Queuecumber, Prefect, Temporal и Celery. |

## Отправьте заказ

Оставьте `orders` запущенным. Откройте показанный адрес Swagger или сохраните его без `/docs` в переменной BASE во втором терминале.

```sh
curl -i "$BASE/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$BASE/orders/BOX-17"
```

Повторите POST. Оба запроса вернут 202 с одним ключом запуска. Если изменить количество на 12, сервер вернёт 409. GET показывает состояние доставки запроса в журнал. При `pending` запрос ждёт пересылки, при `accepted` уже известен ID запуска, при `review` нужна проверка оператором. После приёма запроса [упаковка](fastapi_sqlalchemy/workflows.py) может ещё выполняться. [Сквозной тест](stack.py) дожидается результата и проверяет, что для 11 единиц нужно две коробки. Ctrl+C удалит временные базы.

API работает только с БД заказов. Процесс relay читает её таблицу `qc_starts` и передаёт запрос в отдельную БД журнала. Внешние вызовы выполняйте в activity. Для рабочего сервиса добавьте авторизацию и управляйте бизнес-схемой через свои миграции.

## Дальше

[Настройки приложения](application.py) общие для клиентов. [Каталог воркера](catalog.py) загружает обработчики без FastAPI и Prefect. Для дополнительных пакетов есть отдельный [uv.lock](uv.lock). Выполните `uv sync --locked` и `make test-examples`, чтобы проверить типы, откат транзакции, дубли запросов, результаты и все три HTTP-маршрута.

См. [учебное приложение](labels.py), [снимки](snapshot/__init__.py), [групповые операции](vm_batch/__init__.py) и [расписания](scheduler/__init__.py). В [lab](lab/) лежат вспомогательные приложения для приёмочных тестов.
