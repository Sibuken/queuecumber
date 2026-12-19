# Матрица требований и приёмки

В каждой строке соответствие требования, исходных решений, задачи, зависимостей и сценария. «База» обозначает технические предпосылки продукта. Номера решений расшифрованы в [ТЗ](SPEC.md). Для поиска внутри файла используйте указанный идентификатор. Статус реализации хранится в чек-листах задач и [журнале](PROGRESS.md).

| Требование | Решение | Задача | Зависимости | Приёмка | Что проверяем |
| --- | --- | --- | --- | --- | --- |
| [QC-101](specs/001-recovery/spec.md) | 39 | [T101](specs/001-recovery/tasks.md) | — | [AC-101](specs/001-recovery/acceptance.feature) | Каркас и сборка |
| [QC-102](specs/001-recovery/spec.md) | База | [T102](specs/001-recovery/tasks.md) | T101 | [AC-102](specs/001-recovery/acceptance.feature) | Миграции и границы данных |
| [QC-103](specs/001-recovery/spec.md) | 4C | [T103](specs/001-recovery/tasks.md) | T102 | [AC-103](specs/001-recovery/acceptance.feature) | Атомарная постановка workflow |
| [QC-104](specs/001-recovery/spec.md) | База | [T104](specs/001-recovery/tasks.md) | T102 | [AC-104](specs/001-recovery/acceptance.feature) | Владение и защита записи |
| [QC-105](specs/001-recovery/spec.md) | База | [T105](specs/001-recovery/tasks.md) | T103, T104 | [AC-105](specs/001-recovery/acceptance.feature) | Пробуждение без периодической задержки |
| [QC-106](specs/001-recovery/spec.md) | База | [T106](specs/001-recovery/tasks.md) | T101 | [AC-106](specs/001-recovery/acceptance.feature) | Контракт Rust и Python |
| [QC-107](specs/001-recovery/spec.md) | 1B, 4C | [T107](specs/001-recovery/tasks.md) | T103, T104, T106 | [AC-107](specs/001-recovery/acceptance.feature) | Прямой вызов activity |
| [QC-108](specs/001-recovery/spec.md) | 2A | [T108](specs/001-recovery/tasks.md) | T104, T107 | [AC-108](specs/001-recovery/acceptance.feature) | Детерминированное воспроизведение |
| [QC-109](specs/001-recovery/spec.md) | База | [T109](specs/001-recovery/tasks.md) | T105, T108 | [AC-109](specs/001-recovery/acceptance.feature) | Таймер и повторная проверка |
| [QC-110](specs/001-recovery/spec.md) | 3A | [T110](specs/001-recovery/tasks.md) | T104, T107 | [AC-110](specs/001-recovery/acceptance.feature) | Неизвестный внешний эффект |
| [QC-111](specs/001-recovery/spec.md) | 39 | [T111](specs/001-recovery/tasks.md) | T109, T110 | [AC-111](specs/001-recovery/acceptance.feature) | Сквозное восстановление после потери контейнера |
| [QC-201](specs/002-runtime/spec.md) | База | [T201](specs/002-runtime/tasks.md) | T111 | [AC-201](specs/002-runtime/acceptance.feature) | Ресурсы процесса |
| [QC-202](specs/002-runtime/spec.md) | База | [T202](specs/002-runtime/tasks.md) | T201 | [AC-202](specs/002-runtime/acceptance.feature) | Изоляция нагрузки |
| [QC-203](specs/002-runtime/spec.md) | База | [T203](specs/002-runtime/tasks.md) | T202 | [AC-203](specs/002-runtime/acceptance.feature) | Готовность и отказ процесса |
| [QC-204](specs/002-runtime/spec.md) | 17B | [T204](specs/002-runtime/tasks.md) | T203 | [AC-204](specs/002-runtime/acceptance.feature) | Смена ревизий |
| [QC-205](specs/002-runtime/spec.md) | 18A | [T205](specs/002-runtime/tasks.md) | T204 | [AC-205](specs/002-runtime/acceptance.feature) | Плановый drain и фактическая остановка |
| [QC-206](specs/002-runtime/spec.md) | 40 | [T206](specs/002-runtime/tasks.md) | T205 | [AC-206](specs/002-runtime/acceptance.feature) | Перезапуск без бесконечной смены процессов |
| [QC-301](specs/003-workflow/spec.md) | 2A | [T301](specs/003-workflow/tasks.md) | T206 | [AC-301](specs/003-workflow/acceptance.feature) | Эволюция кода и ошибок |
| [QC-302](specs/003-workflow/spec.md) | 5C, 6B, 7C | [T302](specs/003-workflow/tasks.md) | T301 | [AC-302](specs/003-workflow/acceptance.feature) | Дочерние запуски и collect |
| [QC-303](specs/003-workflow/spec.md) | 8B | [T303](specs/003-workflow/tasks.md) | T301 | [AC-303](specs/003-workflow/acceptance.feature) | Сигнал до ожидания и гонка с таймером |
| [QC-304](specs/003-workflow/spec.md) | 9C, 13C, 3A | [T304](specs/003-workflow/tasks.md) | T301 | [AC-304](specs/003-workflow/acceptance.feature) | Компенсации |
| [QC-305](specs/003-workflow/spec.md) | 15A, 7C | [T305](specs/003-workflow/tasks.md) | T302, T303 | [AC-305](specs/003-workflow/acceptance.feature) | Отмена без каскада |
| [QC-306](specs/003-workflow/spec.md) | 16B | [T306](specs/003-workflow/tasks.md) | T303, T305 | [AC-306](specs/003-workflow/acceptance.feature) | Бюджеты времени |
| [QC-307](specs/003-workflow/spec.md) | 27B, 10C | [T307](specs/003-workflow/tasks.md) | T302, T304 | [AC-307](specs/003-workflow/acceptance.feature) | Дедупликация активной работы |
| [QC-308](specs/003-workflow/spec.md) | 12C | [T308](specs/003-workflow/tasks.md) | T306, T307 | [AC-308](specs/003-workflow/acceptance.feature) | Ручной повтор завершённой операции |
| [QC-401](specs/004-scheduling/spec.md) | 19A | [T401](specs/004-scheduling/tasks.md) | T308 | [AC-401](specs/004-scheduling/acceptance.feature) | Регистрация и выбор очереди |
| [QC-402](specs/004-scheduling/spec.md) | 11C, 14A, 28C | [T402](specs/004-scheduling/tasks.md) | T401 | [AC-402](specs/004-scheduling/acceptance.feature) | Окно группы и общий ключ |
| [QC-403](specs/004-scheduling/spec.md) | 20B, 21B | [T403](specs/004-scheduling/tasks.md) | T402 | [AC-403](specs/004-scheduling/acceptance.feature) | Справедливый выбор |
| [QC-404](specs/004-scheduling/spec.md) | 22B | [T404](specs/004-scheduling/tasks.md) | T402 | [AC-404](specs/004-scheduling/acceptance.feature) | Общий бюджет частоты |
| [QC-405](specs/004-scheduling/spec.md) | 24C | [T405](specs/004-scheduling/tasks.md) | T401 | [AC-405](specs/004-scheduling/acceptance.feature) | Владение расписаниями |
| [QC-406](specs/004-scheduling/spec.md) | 25B, 26B | [T406](specs/004-scheduling/tasks.md) | T403, T404, T405 | [AC-406](specs/004-scheduling/acceptance.feature) | Пропуски и пересечения |
| [QC-501](specs/005-control/spec.md) | 35 | [T501](specs/005-control/tasks.md) | T406 | [AC-501](specs/005-control/acceptance.feature) | Права на каждое действие |
| [QC-502](specs/005-control/spec.md) | 4C, 24C, 35 | [T502](specs/005-control/tasks.md) | T501 | [AC-502](specs/005-control/acceptance.feature) | Версионированный API и CLI |
| [QC-503](specs/005-control/spec.md) | 3A, 12C, 35, 38 | [T503](specs/005-control/tasks.md) | T502 | [AC-503](specs/005-control/acceptance.feature) | Проверяемое вмешательство |
| [QC-504](specs/005-control/spec.md) | 37 | [T504](specs/005-control/tasks.md) | T501, T502 | [AC-504](specs/005-control/acceptance.feature) | Снимок и поток обновлений |
| [QC-505](specs/005-control/spec.md) | 37 | [T505](specs/005-control/tasks.md) | T504 | [AC-505](specs/005-control/acceptance.feature) | Единая панель кластеров |
| [QC-506](specs/005-control/spec.md) | 38 | [T506](specs/005-control/tasks.md) | T503, T505 | [AC-506](specs/005-control/acceptance.feature) | Уведомления через outbox |
| [QC-601](specs/006-observability/spec.md) | 31B, 32B | [T601](specs/006-observability/tasks.md) | T506 | [AC-601](specs/006-observability/acceptance.feature) | Логи без блокировки работы |
| [QC-602](specs/006-observability/spec.md) | 32B, 39 | [T602](specs/006-observability/tasks.md) | T601 | [AC-602](specs/006-observability/acceptance.feature) | Метрики и трассы |
| [QC-603](specs/006-observability/spec.md) | 33B | [T603](specs/006-observability/tasks.md) | T601 | [AC-603](specs/006-observability/acceptance.feature) | Управляемое удаление |
| [QC-604](specs/006-observability/spec.md) | 29B, 34 | [T604](specs/006-observability/tasks.md) | T602, T603 | [AC-604](specs/006-observability/acceptance.feature) | От заявки к ресурсам |
| [QC-605](specs/006-observability/spec.md) | 30A, 34 | [T605](specs/006-observability/tasks.md) | T604 | [AC-605](specs/006-observability/acceptance.feature) | Фактическая временная ось |
| [QC-606](specs/006-observability/spec.md) | 12C, 24C, 35, 38 | [T606](specs/006-observability/tasks.md) | T605 | [AC-606](specs/006-observability/acceptance.feature) | Действия оператора |
| [QC-607](specs/006-observability/spec.md) | 34, 36 | [T607](specs/006-observability/tasks.md) | T606 | [AC-607](specs/006-observability/acceptance.feature) | Безопасное обновление UI |
| [QC-701](specs/007-release/spec.md) | 17B, 18A, 23B | [T701](specs/007-release/tasks.md) | T607 | [AC-701](specs/007-release/acceptance.feature) | Обновление двух групп |
| [QC-702](specs/007-release/spec.md) | 23B | [T702](specs/007-release/tasks.md) | T701 | [AC-702](specs/007-release/acceptance.feature) | Пробуждение с нуля |
| [QC-703](specs/007-release/spec.md) | 3A, 27B | [T703](specs/007-release/tasks.md) | T701 | [AC-703](specs/007-release/acceptance.feature) | Надёжная отправка из другой БД |
| [QC-704](specs/007-release/spec.md) | 3A, 39 | [T704](specs/007-release/tasks.md) | T702, T703 | [AC-704](specs/007-release/acceptance.feature) | Восстановление и аварии |
| [QC-705](specs/007-release/spec.md) | 36 | [T705](specs/007-release/tasks.md) | T701 | [AC-705](specs/007-release/acceptance.feature) | Проверяемая поставка |
| [QC-706](specs/007-release/spec.md) | 39, 40 | [T706](specs/007-release/tasks.md) | T704, T705 | [AC-706](specs/007-release/acceptance.feature) | Цена и границы работы |
| [QC-801](specs/008-backends/spec.md) | 39 | [T801](specs/008-backends/tasks.md) | T706 | [AC-801](specs/008-backends/acceptance.feature) | Общий набор проверок |
| [QC-802](specs/008-backends/spec.md) | 39 | [T802](specs/008-backends/tasks.md) | T801 | [AC-802](specs/008-backends/acceptance.feature) | Redis без PostgreSQL |
| [QC-803](specs/008-backends/spec.md) | 39 | [T803](specs/008-backends/tasks.md) | T802 | [AC-803](specs/008-backends/acceptance.feature) | RabbitMQ с отдельным журналом |
| [QC-804](specs/008-backends/spec.md) | 39, 40 | [T804](specs/008-backends/tasks.md) | T803 | [AC-804](specs/008-backends/acceptance.feature) | Регрессия профилей |
