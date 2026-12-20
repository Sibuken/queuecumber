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
