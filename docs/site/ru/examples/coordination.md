# Снимки дисков, партии и квоты

На каждой вкладке открыт `__init__.py` отдельного пакета. Эти модули регистрируют workflow для тестового окружения. У них собственные приложения. В [каталог демонстрационного воркера](stack.md) они не входят.

- **snapshot** создаёт снимок диска и проверяет его состояние. Проследите передачу `ctx.effect_id` провайдеру, затем найдите в `check_effect` пример [сверки неизвестного результата](../guides/recovery.md).
- **vm_batch** запускает до десяти дочерних workflow одновременно. Посмотрите, как `batch` обрабатывает ошибку в одной ветви и как `saga` регистрирует компенсации.
- **scheduler** распределяет работу по очередям. Сравните `reject` и `wait`, когда двум запускам нужен один диск. Найти причину блокировки поможет [диагностика очереди](../guides/queues.md).

{% list tabs %}

- snapshot

  {% code "/examples/snapshot/__init__.py" lang="python" %}

- vm_batch

  {% code "/examples/vm_batch/__init__.py" lang="python" %}

- scheduler

  {% code "/examples/scheduler/__init__.py" lang="python" %}

{% endlist %}

[Имитатор провайдера и тестовые компоненты на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/lab) · [Сигналы и партии](../guides/coordination.md)

## Ручной запуск снимка через API управления

Только для этого примера укажите в `QUEUECUMBER_LISTEN_DSN` подключение к журналу снимков и после `queuecumber db migrate` выполните `python -m examples.snapshot.setup_manual`. Пример создаст таблицу `snapshot_example.manual_operations`. Обработчик запишет диск и оператора в той же транзакции, что и запуск. Запускам через SDK эта таблица не нужна.
