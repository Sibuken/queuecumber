# Установка и обновление журнала PostgreSQL

Определите, в какой базе будет храниться история workflow. В [общей базе](../guides/databases.md) выполните миграцию журнала наряду с миграциями приложения. Если базы разные, примените её только к базе журнала. Для базы заказов есть [отдельный установщик outbox](outbox.md).

## 1. Проверьте целевую базу

Миграции SQL встроены в бинарник Rust. В `QUEUECUMBER_LISTEN_DSN` укажите прямое подключение к PostgreSQL от имени владельца журнала. Через это же подключение проверьте целевую базу.

```sql
SELECT current_database(), current_user,
       to_regclass('queuecumber.schema_version') AS protocol_table,
       to_regclass('queuecumber.schema_migrations') AS revision_table;

SELECT schemaname FROM pg_catalog.pg_tables WHERE tablename = 'qc_starts';
```

В пустой базе таблиц протокола и ревизии ещё нет. Если вы попали в базу приложения с outbox, остановитесь и проверьте DSN. Установщик откажется создавать новый журнал в базе, где уже есть таблица `qc_starts`, даже в другой схеме.

## 2. Примените миграции и зарегистрируйте приложение

Для первой установки с обработчиками этикеток выполните команды из корня репозитория. При обновлении работающего сервиса укажите путь импорта и неизменяемый идентификатор новой сборки воркера.

```bash
export QUEUECUMBER_APP=examples.labels:app
export QUEUECUMBER_BUILD=001
queuecumber db migrate
```

Для описания обработчиков CLI загружает указанное Python-приложение. Rust берёт рекомендательную блокировку PostgreSQL, применяет встроенные миграции через Refinery, проверяет протокол хранилища и публикует обработчики, ограничения частоты и расписания. Всё выполняется в одной транзакции. При конфликте изменения откатываются. Повторный запуск проверяет контрольные суммы и пропускает применённые ревизии.

### Запуск без Python на сервере базы данных

Экспортируйте каталог там, где установлено приложение. Используйте файл из доверенной сборки. Обновляйте его при каждом изменении сборки.

```bash
QUEUECUMBER_APP=examples.labels:app QUEUECUMBER_BUILD=001 queuecumber catalog export > catalog.json
```

Передайте файл на сервер миграций и выполните команду.

```bash
QUEUECUMBER_CATALOG_FILE=./catalog.json queuecumber db migrate
```

Чтобы заранее подготовить пустую схему, выполните `queuecumber db migrate --schema-only`. Перед запуском воркеров опубликуйте каталог полной командой.

## 3. Проверьте журнал

```sql
SELECT version, name, applied_on, checksum FROM queuecumber.schema_migrations ORDER BY version;
SELECT version FROM queuecumber.schema_version;
SELECT name FROM queuecumber.catalog
WHERE name IN ('orders.pack.v1', 'orders.label.v1')
ORDER BY name;
```

| Проверка | Ожидаемый результат |
| --- | --- |
| `queuecumber.schema_migrations` | Текущая сборка устанавливает `1 journal`, `2 result_notify`, `4 timer_lease_batches`, `5 parent_completion`, `6 retention_backlog`, `7 retention_categories`, `8 fifo_claim` и `9 log_budget` |
| `queuecumber.schema_version` | Версия протокола хранения воркера `1` |
| `queuecumber.catalog` | В этом примере оба обработчика этикеток |

Приложение может хранить собственную таблицу версий Alembic в своей схеме. Если миграции приложения анализируют все схемы, исключите `queuecumber` из автогенерации. Проверьте права командой `queuecumber db sql roles` и [назначьте рабочие роли](../deployment/production.md) до запуска воркеров.

## Существующие установки

Журнал версии 0.4.1 можно обновить на месте командой `queuecumber db migrate`. Для версий до 0.4.1 нужен новый журнал. Перенос истории из прежних установщиков Queuecumber не предусмотрен. Сохраните существующий журнал вместе с подходящей версией бинарника. Проверяйте эту сборку в отдельной базе. Если контрольная сумма не совпала, остановите обновление и проверьте сборку. Не подменяйте сохранённую сумму вручную.

V9 вычисляет размер существующих логов и строит индекс по времени. Запланируйте окно обслуживания для перезаписи `log_buffers`. Если используете `qc_worker`, повторно примените права из `queuecumber db sql roles`. Перед запуском воркеров проверьте [общий лимит логов](maintenance.md). При настройках по умолчанию старые сообщения могут удалиться до истечения срока хранения.
