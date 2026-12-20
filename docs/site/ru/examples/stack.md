# Общее приложение и запуск примеров

[API заказов](orders.md), [расчёт раскроя](workloads.md) и [запрос к перевозчику](prefect.md) используют одно приложение. Начните с `application.py`, чтобы увидеть, кто открывает и закрывает пул соединений с базой. Проследите, как импорты в `catalog.py` регистрируют обработчики воркера. Настройки в `settings.py` поступают из переменных окружения.

{% list tabs %}

- application.py

  {% code "/examples/application.py" lang="python" %}

- catalog.py

  {% code "/examples/catalog.py" lang="python" %}

- settings.py

  {% code "/examples/settings.py" lang="python" %}

{% endlist %}

## Запуск временных сервисов

Скрипт собирает воркер, запускает нужные для выбранного примера сервисы и проверяет результат. Найдите `journal`, `orders` и `relay` в файле Compose, чтобы проследить передачу запроса между базами. Реквизиты доступа подходят только для локального тестирования.

{% list tabs %}

- compose.yaml

  {% code "/examples/compose.yaml" lang="yaml" %}

- stack.py

  {% code "/examples/stack.py" lang="python" %}

{% endlist %}

[Каталог примеров](index.md) · [Исходники на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples)
