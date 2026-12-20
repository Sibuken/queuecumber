# Командная строка

Бинарник `queuecumber` собирается через Cargo и входит в Docker-образ. Python-пакет содержит SDK. Локальные команды требуют [настроек соответствующей роли](configuration.md).

## Локальные процессы

| Команда | Назначение |
| --- | --- |
| `queuecumber db migrate` | [Обновить журнал через Alembic](../backend/migrations.md) и опубликовать каталог приложения одной транзакцией |
| `queuecumber outbox migrate` | Создать [qc_starts и индекс](../backend/outbox.md) в базе приложения |
| `queuecumber outbox relay [--watch]` | Передать один пакет в БД Queuecumber или продолжить опрос с --watch |
| `queuecumber outbox status` | Показать число ожидающих заявок, заявок на проверку и задержку |
| `queuecumber worker start` | Запустить супервизор и исполнителей |
| `queuecumber ui` | Запустить API управления и раздачу установленной панели |
| `queuecumber --version` | Показать версию бинарника |

В сборках со встроенным SQL доступны `queuecumber db sql roles`, `queuecumber db sql queue-waits` и `queuecumber db sql queue-locks`. Эти команды выводят SQL без выполнения. См. [роли БД](../deployment/production.md) и [диагностику очереди](../guides/queues.md).

## Прочитайте состояние запуска

Сначала запустите API управления. Учебный стенд упаковки его не запускает. Для примера нужен кластер `demo` и пользователь с доступом к арендатору `shop`. Укажите в `RUN_ID` запуск из этой области. Для каждой команды передавайте свежий одноразовый код входа через стандартный ввод. Не помещайте коды в аргументы команд или логи.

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
  --reason rollout --idempotency-key rollout-b-3 --token-stdin --json
```

При успешном переключении новое поколение равно 4. При потере ответа повторите исходный запрос со свежим кодом входа и тем же ключом идемпотентности. Если при новой операции поколение уже устарело, кто-то успел внести изменение. Прочитайте состояние развёртывания перед следующим решением.

## Команды управления

Пример сеанса приведён в [диагностике заказа](../guides/cli.md). Для запросов к пространству имён укажите кластер и пространство. Для ресурсов арендатора добавьте его идентификатор. При изменениях укажите причину и ключ идемпотентности.

| Ресурс | Команды |
| --- | --- |
| Доступ | `auth login`, `auth status`, `auth logout` |
| Каталог | `cluster list`, `workflow list` |
| Запуски | `run list`, `run get`, `run history`, `run graph`, `run logs`, `run input`, `run result` |
| Действия | `run start`, `run cancel`, `run signal`, `run review`, `run rerun` |
| Расписания | `schedule list`, `schedule get`, `schedule apply`, `schedule pause`, `schedule resume` |
| Инфраструктура | `worker list`, [worker drain](../deployment/shutdown.md), `deployment get`, `deployment activate`, [queue list](../guides/queues.md), `limit list` |
| Диагностика | `review list`, `audit list`, `notification list` |
