# Командная строка

В Docker-образ и платформенные wheel начиная с 0.4.1 входит исполняемый файл `queuecumber`. Следуйте [руководству по установке](../deployment/host.md) и задайте [настройки соответствующей роли](configuration.md).

## Локальные процессы

| Команда | Назначение |
| --- | --- |
| `queuecumber catalog export` | Вывести каталог приложения для [API управления](http.md) |
| `queuecumber db migrate` | [Обновить журнал через Refinery](../backend/migrations.md) и опубликовать каталог приложения одной транзакцией |
| `queuecumber db migrate --schema-only` | Применить встроенные миграции без загрузки приложения и публикации каталога |
| `queuecumber outbox migrate` | Создать [qc_starts и индекс](../backend/outbox.md) в базе приложения |
| `queuecumber outbox relay [--watch]` | Передать один пакет в БД Queuecumber или продолжить опрос с --watch |
| `queuecumber outbox status` | Показать число ожидающих заявок, заявок на проверку и задержку |
| `queuecumber watch PROJECT --file FILE` | Следить за очередью и запускать [воркер Compose](../deployment/compose.md) на хосте Docker |
| `queuecumber watch PROJECT --file FILE --once` | Дождаться работы, при необходимости запустить воркер и вывести время обнаружения задачи в формате JSON |
| `queuecumber watch PROJECT --check-minimum 0` | Перед остановкой последнего воркера проверить регистрацию наблюдателя с тем же проектом и `QC_BUILD` |
| `queuecumber worker plan [--json]` | Показать [расчёт пулов](../deployment/scaling.md) для текущего журнала без запуска воркера |
| `queuecumber worker start` | Запустить супервизор и исполнителей |
| `queuecumber ui` | Запустить API управления и раздачу установленной панели |
| `queuecumber --version` | Показать версию бинарника |

В сборках со встроенным SQL доступны `queuecumber db sql roles`, `queuecumber db sql queue-waits` и `queuecumber db sql queue-locks`. Эти команды выводят SQL без выполнения. См. [роли БД](../deployment/production.md) и [диагностику очереди](../guides/queues.md).

## Прочитайте состояние запуска

Сначала запустите API управления. Учебный стенд упаковки его не запускает. Для примера нужен кластер `demo` и пользователь с доступом к арендатору `shop`. Укажите в `RUN_ID` запуск из этой области. Для каждой команды передавайте API-ключ через стандартный ввод. Не помещайте ключи в аргументы команд или логи.

```bash
queuecumber run get "$RUN_ID" --cluster demo --namespace cloud \
  --tenant shop --token-stdin --json
```

Замените `get` на `history` для чтения событий или на `graph` для просмотра интервалов выполнения. Для логов используйте `run logs "$RUN_ID" --attempt "$ATTEMPT_ID"` с той же областью и дополнительным правом чтения логов.

## Активируйте сборку

Следующая команда меняет развёртывание. Используйте её только после [подготовки переключения](../guides/deploy.md). В примере текущее поколение равно 3 и сборка B готова.

```bash
queuecumber deployment activate cloud --build-id b \
  --expected-generation 3 --cluster demo --namespace cloud \
  --idempotency-key rollout-b-3 --token-stdin --json
```

При успешном переключении новое поколение равно 4. При потере ответа повторите исходный запрос со API-ключом и тем же ключом идемпотентности. Если при новой операции поколение уже устарело, кто-то успел внести изменение. Прочитайте состояние развёртывания перед следующим решением.

## Команды управления

Пример сеанса приведён в [диагностике заказа](../guides/cli.md). Для запросов к пространству имён укажите кластер и пространство. Для ресурсов арендатора добавьте его идентификатор. При изменениях укажите ключ идемпотентности.

| Ресурс | Команды |
| --- | --- |
| Доступ | `auth login`, `auth status`, `auth logout` |
| Каталог | `cluster list`, `workflow list` |
| Запуски | `run list`, `run get`, `run history`, `run graph`, `run logs`, `run input`, `run result` |
| Действия | `run start`, `run cancel`, `run signal`, `run review`, `run rerun` |
| Расписания | `schedule list`, `schedule get`, `schedule apply`, `schedule pause`, `schedule resume` |
| Инфраструктура | `worker list`, [worker drain](../deployment/shutdown.md), `deployment get`, `deployment activate`, [queue list](../guides/queues.md), `limit list` |
| Диагностика | `review list`, `notification list` |

## Команды подписок

См. [проверку правил без брокера](subscriptions.md) и [запуск воркера, создание и ротацию ключей](../deployment/subscriptions.md).

```sh
queuecumber subscriptions validate --plan plan.json
queuecumber subscriptions test --plan plan.json --input event.json
queuecumber subscriptions explain --plan plan.json --input event.json
```

Команда `test` показывает результат с данными сигнала, а `explain` выдаёт сводку без содержимого события.
