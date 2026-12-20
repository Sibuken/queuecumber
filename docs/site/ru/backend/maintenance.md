# Обслуживание журнала PostgreSQL

Если при пустой очереди заканчивается место на диске, отдельно оцените объём хранимой истории, число мёртвых версий строк и рост индексов относительно таблицы.

## Найдите крупнейшие таблицы

```sql
SELECT relname, pg_total_relation_size(relid) AS total_bytes,
       pg_indexes_size(relid) AS index_bytes,
       n_live_tup, n_dead_tup, last_autovacuum, last_autoanalyze
FROM pg_stat_user_tables
WHERE schemaname = 'queuecumber'
ORDER BY total_bytes DESC;

SELECT relname, indexrelname, idx_scan,
       pg_relation_size(indexrelid) AS bytes
FROM pg_stat_user_indexes
WHERE schemaname = 'queuecumber'
ORDER BY bytes DESC;
```

Сравните замеры за типичную нагрузку, включая восстановление и задания по расписанию. Число строк приблизительное. Проверьте момент сброса [статистики PostgreSQL](https://www.postgresql.org/docs/15/monitoring-stats.html). Малое число сканирований само по себе не доказывает избыточность индекса. Проверьте ограничения и планы запросов до изменения индексов из миграций.

## Проверьте сроки хранения

```sql
SELECT success, failure, logs, receipt_ttl, audit_ttl
FROM queuecumber.retention;

SELECT status, count(*) AS past_window, min(closed_at) AS oldest
FROM queuecumber.runs CROSS JOIN queuecumber.retention
WHERE purged_at IS NULL
  AND closed_at <= now() - CASE WHEN status IN ('FAILED','TIMED_OUT')
                                THEN failure ELSE success END
GROUP BY status;
```

По умолчанию история `FAILED` и `TIMED_OUT` хранится 30 дней, остальных закрытых запусков — семь дней. Для буферов логов установлен срок три дня, возможна более ранняя очистка. Квитанции команд хранятся 90 дней, записи аудита — 365 дней. У [ключей запросов](../guides/keys.md) собственный TTL. Ключи без TTL сохраняются бессрочно.

Цикл мониторинга воркера вызывает `queuecumber.cleanup(now(),32)` для очистки небольшими порциями. После удаления истории и узлов графа в записи запуска заполняется `purged_at`. Сама запись остаётся. Дочерний запуск может требоваться родителю. Активные попытки, незавершённые компенсации и шаги на проверке тоже задерживают очистку. Проверьте их до изменения сроков. Не удаляйте связанные строки вручную.

## Если таблица остаётся большой

Обычный [VACUUM](https://www.postgresql.org/docs/15/routine-vacuuming.html) освобождает место для повторного использования внутри таблицы. Если мёртвые версии строк накапливаются, проверьте долгие транзакции, работу autovacuum и темп записи. Подберите настройки autovacuum для отдельных таблиц на копии. Сравните задержку очереди и рост WAL при одинаковой нагрузке. До сокращения сроков выделите место под резервную копию и проверьте [восстановление](../guides/restore.md).
