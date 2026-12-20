# Создайте сервис заказов с нуля

Склад упаковывает по десять товаров в коробку. Напишем API, который примет заказ на одиннадцать товаров, вернёт ссылку для проверки и поручит воркеру рассчитать число коробок. Затем остановим воркер и проверим, что следующий заказ не потеряется. Понадобятся Git, Docker Compose v2 с `--wait`, curl и свободный локальный порт 8000.

## 1. Создайте пакет Python

```bash
mkdir warehouse
cd warehouse
git clone --depth 1 https://github.com/Sibuken/queuecumber.git runtime
mkdir dispatch
touch dispatch/__init__.py
echo runtime > .dockerignore
```

Остальные команды выполняйте в `warehouse/`. Из репозитория собираются Rust-воркер и совместимый с ним Python SDK. Свой код разместите в `dispatch/`. Если в вашей копии репозитория есть это руководство, готовые файлы можно взять из `runtime/docs/site/assets/warehouse/`.

| Файл | Назначение |
| --- | --- |
| `dispatch/models.py` | Общие типы данных для клиента и воркера |
| `dispatch/activities.py` | Реестр приложения и операции, которые можно повторять |
| `dispatch/workflows.py` | Порядок шагов и точка входа воркера |
| `dispatch/api.py` | Валидация HTTP-запросов, пул соединений и границы транзакции |

## 2. Зарегистрируйте обработчики

Сохраните содержимое вкладок в одноимённых файлах внутри `dispatch/`. Импорт `dispatch.workflows` регистрирует оба обработчика в одном `App`. Воркеру не требуется импортировать веб-сервер. Таймер на две секунды позволит увидеть ожидающий заказ. Синхронный расчёт выполняется в пуле `isolated`.

{% list tabs %}

- models.py

  {% code "/assets/warehouse/dispatch/models.py" lang="python" %}

- activities.py

  {% code "/assets/warehouse/dispatch/activities.py" lang="python" %}

- workflows.py

  {% code "/assets/warehouse/dispatch/workflows.py" lang="python" %}

{% endlist %}

## 3. Сохраните заказ и запуск одной транзакцией

Сохраните `schema.sql` в корне проекта. PostgreSQL выполнит его при инициализации пустого каталога данных. Queuecumber устанавливает свой журнал отдельно.

{% code "/assets/warehouse/schema.sql" lang="sql" %}

В `dispatch/api.py` заблокируйте строку заказа на время проверки. Повторный запрос с тем же количеством получит сохранённый ID. При изменении количества API вернёт 409. Если запуск завершится исключением до коммита, запись заказа тоже откатится. Для разных баз используйте [доставку через outbox](../backend/outbox.md).

{% code "/assets/warehouse/dispatch/api.py" lang="python" %}

## 4. Запустите сервисы

Сохраните оба файла рядом со `schema.sql`. Мигратор и воркер должны использовать `dispatch.workflows:app` и одну сборку. API может стартовать сразу после подготовки схемы. Эти реквизиты доступа и HTTP без авторизации подходят только для локального упражнения.

{% list tabs %}

- Dockerfile

  {% code "/assets/warehouse/Dockerfile" lang="dockerfile" %}

- compose.yaml

  {% code "/assets/warehouse/compose.yaml" lang="yaml" %}

{% endlist %}

```bash
docker build -t dispatch-base:local runtime
docker build -t dispatch:local .
docker compose up -d --wait worker api
docker compose ps -a
```

Убедитесь, что `migrate` завершился с кодом 0, а `worker` перешёл в состояние `healthy`. Дождитесь сообщения о запуске API в `docker compose logs api`.

## 5. Отправьте заказ и проверьте работу при простое

```bash
base=http://127.0.0.1:8000
curl -i "$base/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$base/orders/BOX-17"
```

Повторяйте GET, пока не увидите `{"state":"SUCCEEDED","boxes":2}`. Повторите POST, сравните ID запуска, затем замените 11 на 12 и проверьте ответ HTTP 409. Теперь остановите только воркер.

```bash
docker compose stop worker
curl -i "$base/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-18","units":21}'
curl "$base/orders/BOX-18"
docker compose start worker
curl "$base/orders/BOX-18"
```

Пока воркер выключен, ожидайте `QUEUED`. После старта опрашивайте тот же адрес до появления трёх коробок. Другие результаты описаны в [жизненном цикле запуска](../concepts/lifecycle.md). После упражнения `docker compose down -v` удалит контейнеры этого проекта и временную БД.

## 6. Разверните своё приложение

1. Адаптируйте [интеграционные тесты PostgreSQL](../guides/testing-postgres.md) к своим обработчикам. Зафиксируйте ревизию и зависимости API. Опубликуйте неизменяемый образ с пакетом.
2. Перенесите `schema.sql` в миграции приложения. Разделите учётные записи, добавьте аутентификацию и проверку доступа к заказу. Замените фиксированное значение `shop` на арендатора из проверенного контекста и включите его в ключ заказа и запросы.
3. Выполните `queuecumber db migrate` один раз с тем же образом и каталогом. Разверните API отдельно от воркеров в [Compose](../deployment/compose.md) или [Kubernetes](../deployment/kubernetes.md). Укажите воркеру `dispatch.workflows:app`. На тестовом заказе проверьте [готовность, запас ресурсов и откат](../deployment/production.md), затем направьте трафик.
