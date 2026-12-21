# Документация Queuecumber

Queuecumber — движок для выполнения workflow на Python. Он подходит, если вы уже храните данные приложения в PostgreSQL и хотите, чтобы обработка продолжалась после сбоев. PostgreSQL хранит очередь, таймеры и историю выполнения. Отдельный брокер сообщений не нужен.

## Почему Queuecumber

Что будет, если API сохранит заказ, но из-за сбоя не успеет передать его на склад? С Queuecumber можно **сохранить заказ и поставить его в очередь в одной [транзакции SQLAlchemy](integrations/sqlalchemy.md)**. После коммита воркер найдёт задание, даже если API уже недоступен. Если заказ и история workflow хранятся в разных базах, сохраните запрос на запуск вместе с заказом через [outbox](backend/outbox.md).

Если воркер остановится после проверки остатков, другой воркер [продолжит обработку по истории](concepts/execution.md) и использует уже записанный результат. А если перевозчик мог оформить доставку, но ответ потерялся, Queuecumber может [приостановить обработку для сверки](guides/recovery.md), чтобы вы могли проверить заявку перед повторной отправкой.

Для независимых задач через RabbitMQ рассмотрите Celery и Taskiq, для кэширования результатов между запусками — Prefect, для долгих workflow с обновлением истории через Continue-As-New — Temporal. [Сравнить возможности всех пяти решений](concepts/comparison.md).

## От первой этикетки до приёма заказов

1. [Попробуйте Python SDK](tutorial/quickstart.md) на своём компьютере.
2. [Запустите воркер](tutorial/first-workflow.md), дважды отправьте заказ и сравните идентификаторы запусков.
3. [Примите заказ через FastAPI](integrations/fastapi.md) и проследите его путь от транзакции SQLAlchemy до упаковки.
4. [Подготовьте сервис к эксплуатации](deployment/production.md) и проверьте восстановление после перезапуска.

В [каталоге примеров](examples/index.md) можно прочитать код, выбрать команду запуска и сверить результат. Начните с [локального workflow](examples/hello.md) или проследите [путь заказа через FastAPI и SQLAlchemy](examples/orders.md).

[Соберите сервис склада с нуля](tutorial/application.md) с FastAPI, PostgreSQL и воркером. Затем попробуйте [семь практических сценариев](recipes/index.md).

## Найдите нужное руководство

| Задача | С чего начать |
| --- | --- |
| Понять, что происходит при потере воркера | [Архитектура](concepts/architecture.md) · [Воспроизведение](concepts/execution.md) · [Гарантии](concepts/guarantees.md) |
| Написать workflow | [Запуск](guides/start.md) · [Сигналы и партии](guides/coordination.md) |
| Проверить workflow | [Воспроизведение в памяти](guides/testing.md) · [Подмена бэкенда](backend/contract.md) · [Интеграционные тесты с PostgreSQL](guides/testing-postgres.md) |
| Выбрать режим выполнения | [Auto, I/O и CPU](guides/pools.md) · [Расписания](guides/scheduling.md) · [Пересечения](guides/schedule-policies.md) |
| Настроить Backend | [Клиент PostgreSQL](backend/client.md) · [Структура БД](guides/databases.md) · [Миграции Refinery](backend/migrations.md) · [Outbox](backend/outbox.md) |
| Подключить приложение | [FastAPI](integrations/fastapi.md) · [SQLAlchemy](integrations/sqlalchemy.md) · [Redis](integrations/redis.md) · [Переход с Prefect](integrations/prefect.md) |
| Развернуть воркеры | [Linux](deployment/host.md) · [Docker Compose](deployment/compose.md) · [Kubernetes](deployment/kubernetes.md) |
| Изменить число воркеров или версию | [Масштабирование](deployment/scaling.md) · [Плавная остановка](deployment/shutdown.md) · [Обновление](guides/deploy.md) |
| Настроить наблюдаемость | [Prometheus и Grafana](observability/metrics.md) · [Логи и OpenTelemetry](observability/traces.md) |
| Найти причину задержки | [CLI](guides/cli.md) · [Метрики](guides/monitoring.md) · [Очереди](guides/queues.md) · [Поиск неисправностей](reference/troubleshooting.md) |
| Восстановить обработку заказа | [История запуска](guides/inspect.md) · [Безопасный повтор](guides/recovery.md) · [Восстановление БД](guides/restore.md) |

## Справочники

[Python SDK](reference/python.md) · [HTTP API](reference/http.md) · [Глоссарий](concepts/glossary.md) · [Конфигурация](reference/configuration.md) · [Команды CLI](reference/cli.md) · [Примеры](examples/index.md)

[English edition](../en/index.md)
