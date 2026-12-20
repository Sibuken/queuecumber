# Сравнение движков workflow и очередей задач

Заказ поступает через FastAPI. Воркер проверяет остатки, ждёт согласования и печатает этикетку. Что произойдёт, если воркер остановится сразу после того, как принтер принял задание? Для такого случая начните с раздела [Восстановление и ожидание](#vosstanovlenie-i-ozhidanie). Для регулярной проверки остатков откройте раздел [Расписания](#raspisaniya).

В таблицах сравниваются приложения на Python при самостоятельном развёртывании. **Да** означает, что проект предоставляет функцию, в том числе через собственный дополнительный пакет или сервис. **Нет** означает, что в документации проекта нет готового решения для этого сценария. Его можно реализовать в приложении или подобрать сторонний пакет. Под задачей здесь также понимается activity в Queuecumber и Temporal.

## Задачи и workflow

| Возможность | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Синхронные задачи на Python | **Да** | **Да** | **Да** | **Да** | **Да** |
| Задачи `async def` без обёртки | **Да** | **Да** | **Да** | Нет | **Да** |
| Передача результата следующему шагу | **Да** | **Да** | **Да** | **Да** | **Да** |
| Автоповторы при ошибке | **Да** | **Да** | **Да** | **Да** | **Да** |
| Дочерний workflow с отдельным запуском | **Да** | **Да** | **Да** | Нет | Нет |
| Кэш по входным данным между запусками | Нет | **Да** | Нет | Нет | Нет |

[Пулы Queuecumber](../guides/pools.md), [задачи Prefect](https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run), [Python-воркер Temporal](https://github.com/temporalio/sdk-python) и [воркер Taskiq](https://github.com/taskiq-python/taskiq) исполняют корутины напрямую. В Celery вызов `apply_async()` отправляет сообщение. [Стандартные пулы воркера](https://docs.celeryq.dev/en/stable/userguide/concurrency/) не выполняют `await` для задачи `async def`.

Для автоматических повторов настройте [политику Queuecumber](../guides/recovery.md), [повторы задач Prefect](https://docs.prefect.io/v3/concepts/tasks), [политику Temporal](https://docs.temporal.io/develop/python/activities/timeouts), [autoretry в Celery](https://docs.celeryq.dev/en/stable/userguide/tasks.html) или [middleware в Taskiq](https://taskiq-python.github.io/available-components/middlewares.html).

Для последовательной обработки в Celery есть [цепочки Canvas](https://docs.celeryq.dev/en/stable/userguide/canvas.html), в Taskiq — [taskiq-pipelines](https://github.com/taskiq-python/taskiq-pipelines). Если в партии нужно отслеживать каждый заказ как отдельный workflow, посмотрите [дочерние запуски Queuecumber](../guides/coordination.md), [subflows в Prefect](https://docs.prefect.io/v3/concepts/flows) и [Child Workflows в Temporal](https://docs.temporal.io/child-workflows).

[Кэш Prefect](https://docs.prefect.io/v3/concepts/caching) позволяет повторно использовать сохранённый результат в другом запуске при совпадении ключа. Например, `TASK_SOURCE + INPUTS` учитывает исходный код функции и аргументы. Возврат того же запуска при повторной отправке запроса — отдельная [гарантия идемпотентности](guarantees.md).

## Восстановление и ожидание

| Возможность | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Детерминированное воспроизведение по истории | **Да** | Нет | **Да** | Нет | Нет |
| Таймер внутри workflow с сохранением состояния | **Да** | Нет | **Да** | Нет | Нет |
| Приостановка запуска до получения данных извне | **Да** | **Да** | **Да** | Нет | Нет |
| Таймаут heartbeat отдельной попытки | **Да** | Нет | **Да** | Нет | Нет |
| Continue-As-New с тем же ID workflow | Нет | Нет | **Да** | Нет | Нет |
| Очередь на сверку операций с неизвестным исходом | **Да** | Нет | Нет | Нет | Нет |

Таймер освобождает слот. Когда время истечёт, продолжить тот же workflow может другой воркер. [Queuecumber](execution.md) и [Temporal](https://docs.temporal.io/encyclopedia/event-history) воспроизводят решения по истории. Чтобы дождаться согласования, используйте [сигнал Queuecumber](../guides/coordination.md), [приостановку с запросом данных в Prefect](https://docs.prefect.io/v3/advanced/interactive) или [Signal в Temporal](https://docs.temporal.io/develop/python/workflows/message-passing).

Таймаут heartbeat ограничивает паузу между сообщениями о прогрессе одной попытки. См. [таймауты Queuecumber](../reference/python.md) и [таймауты activity в Temporal](https://docs.temporal.io/develop/python/activities/timeouts). Чтобы ограничить рост истории долгого workflow, в Temporal есть [Continue-As-New](https://docs.temporal.io/develop/python/workflows/continue-as-new).

Если принтер мог принять задание, перед повтором проверьте квитанцию. Queuecumber может [отправить операцию на сверку](../guides/recovery.md) в состоянии `NEEDS_REVIEW`. По одной истории workflow нельзя определить, напечатал ли принтер этикетку.

## Расписания

| Возможность | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Cron и фиксированные интервалы | **Да** | **Да** | **Да** | **Да** | **Да** |
| Пропуск старта при активном запуске | **Да** | **Да** | **Да** | Нет | Нет |
| Правила повторения RRULE | Нет | **Да** | Нет | Нет | Нет |
| Восход и закат по координатам | Нет | Нет | Нет | **Да** | Нет |

Чтобы две проверки остатков по расписанию не пересекались, задайте [политику overlap в Queuecumber](../guides/schedule-policies.md) со значением `SKIP` или выберите [Skip в Temporal](https://docs.temporal.io/schedule). В Prefect задайте [лимит одновременных запусков deployment](https://docs.prefect.io/v3/concepts/deployments) равным единице и выберите `CANCEL_NEW`. Prefect отменит новый запуск. Ограничение действует на весь deployment.

[Расписания Prefect](https://docs.prefect.io/v3/concepts/schedules) поддерживают RRULE для календарных исключений. [Celery beat](https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html) с дополнением `solar` учитывает восход и закат. [Taskiq Scheduler](https://taskiq-python.github.io/guide/scheduling-tasks.html) читает расписания из настроенных источников. Для Celery и Taskiq предусмотрите защиту от пересечений, если предыдущая проверка затянется.

## Интеграция с приложением и эксплуатация

| Возможность | Queuecumber | Prefect | Temporal | Celery | Taskiq |
| --- | :---: | :---: | :---: | :---: | :---: |
| Распределённое выполнение без PostgreSQL | Нет | **Да** | **Да** | **Да** | **Да** |
| RabbitMQ как брокер задач | Нет | Нет | Нет | **Да** | **Да** |
| Внедрение зависимостей FastAPI в задачи | Нет | Нет | Нет | Нет | **Да** |
| Старт в транзакции `AsyncSession` приложения | **Да** | Нет | Нет | Нет | Нет |
| Outbox в PostgreSQL с процессом доставки | **Да** | Нет | Нет | Нет | Нет |
| Веб-панель от разработчиков проекта | **Да** | **Да** | **Да** | Нет | Нет |

[Воркеры Queuecumber](architecture.md) используют PostgreSQL для очереди и истории выполнения. В простой конфигурации [Prefect Server](https://docs.prefect.io/v3/how-to-guides/self-hosted/server-cli) может работать с SQLite. [Temporal Server](https://docs.temporal.io/temporal-service/persistence) поддерживает MySQL. В Celery брокером может служить [PostgreSQL с PGMQ](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/pgmq.html). Для Taskiq есть [сторонний брокер на PostgreSQL](https://github.com/z22092/taskiq-postgresql).

Общая база данных сама по себе не гарантирует общую транзакцию. Queuecumber позволяет [зафиксировать заказ и запуск одной транзакцией](../integrations/sqlalchemy.md). При разных базах [процесс доставки outbox](../backend/outbox.md) передаёт сохранённые запросы. В Celery [обработчик Django](https://docs.celeryq.dev/en/stable/django/first-steps-with-django.html) публикует сообщение после коммита. Сбой между коммитом и публикацией может оставить заказ без задачи.

[Celery](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html) и [Taskiq](https://taskiq-python.github.io/available-components/brokers.html) могут доставлять задачи через RabbitMQ. Пакет [taskiq-fastapi](https://github.com/taskiq-python/taskiq-fastapi) подключает общие зависимости в воркере через `TaskiqDepends`. Исходный HTTP-запрос остаётся в процессе API. Для отправки заказа из FastAPI в Queuecumber см. [пример обработчика](../integrations/fastapi.md).

Для просмотра запусков доступны [панель Queuecumber](../guides/inspect.md), [интерфейс сервера Prefect](https://docs.prefect.io/v3/how-to-guides/self-hosted/server-cli) и [Temporal Web UI](https://docs.temporal.io/web-ui). Среди отдельных проектов для мониторинга — [Flower для Celery](https://docs.celeryq.dev/en/stable/userguide/monitoring.html) и [Taskiq Dashboard](https://github.com/danfimov/taskiq-dashboard).
