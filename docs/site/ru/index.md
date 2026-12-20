# Документация Queuecumber

Queuecumber выполняет workflow на Python и сохраняет историю в PostgreSQL. Воркер может продолжить обработку заказа после перезапуска, дождаться подтверждения или повторить запрос к складу.

## От первой этикетки до приёма заказов

1. [Попробуйте Python SDK](tutorial/quickstart.md) на своём компьютере.
2. [Запустите воркер](tutorial/first-workflow.md), дважды отправьте заказ и сравните идентификаторы запусков.
3. [Примите заказ через FastAPI](integrations/fastapi.md) и проследите его путь от транзакции SQLAlchemy до упаковки.
4. [Подготовьте сервис к эксплуатации](deployment/production.md) и проверьте восстановление после перезапуска.

## Найдите нужное руководство

| Задача | С чего начать |
| --- | --- |
| Понять, что происходит при потере воркера | [Архитектура](concepts/architecture.md) · [Воспроизведение](concepts/execution.md) · [Гарантии](concepts/guarantees.md) |
| Написать workflow | [Запуск](guides/start.md) · [Сигналы и партии](guides/coordination.md) · [Тестирование](guides/testing.md) |
| Выбрать режим выполнения | [Auto, I/O и CPU](guides/pools.md) · [Расписания](guides/scheduling.md) · [Пересечения](guides/schedule-policies.md) |
| Настроить Backend | [Клиент PostgreSQL](backend/client.md) · [Структура БД](guides/databases.md) · [Миграции Alembic](backend/migrations.md) · [Outbox](backend/outbox.md) |
| Подключить приложение | [FastAPI](integrations/fastapi.md) · [SQLAlchemy](integrations/sqlalchemy.md) · [Redis](integrations/redis.md) · [Переход с Prefect](integrations/prefect.md) |
| Развернуть воркеры | [Linux](deployment/host.md) · [Docker Compose](deployment/compose.md) · [Kubernetes](deployment/kubernetes.md) |
| Изменить число воркеров или версию | [Масштабирование](deployment/scaling.md) · [Плавная остановка](deployment/shutdown.md) · [Обновление](guides/deploy.md) |
| Настроить наблюдаемость | [Prometheus и Grafana](observability/metrics.md) · [Логи и OpenTelemetry](observability/traces.md) |
| Найти причину задержки | [CLI](guides/cli.md) · [Метрики](guides/monitoring.md) · [Очереди](guides/queues.md) · [Поиск неисправностей](reference/troubleshooting.md) |
| Восстановить обработку заказа | [История запуска](guides/inspect.md) · [Безопасный повтор](guides/recovery.md) · [Восстановление БД](guides/restore.md) |

## Справочники

[Python SDK](reference/python.md) · [Конфигурация](reference/configuration.md) · [Команды CLI](reference/cli.md) · [Примеры с кодом](https://github.com/Sibuken/queuecumber/tree/master/examples)

[English edition](../en/index.md)
