# Развёртывание через Docker Compose

Для запуска базы и воркера вместе пройдите [урок про этикетки](../tutorial/first-workflow.md). Для существующего журнала PostgreSQL используйте [examples/deployment/compose/compose.yaml](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/compose/compose.yaml). Этот файл запускает воркеры в существующей сети Docker.

## Соберите образ и выполните миграции

Из корня репозитория задайте `QC_NETWORK` с именем сети, из которой доступна PostgreSQL. Передайте через хранилище секретов прямое подключение владельца `QUEUECUMBER_LISTEN_DSN` для миграции и отдельное `WORKER_DSN` для службы. В примере используются обработчики этикеток из образа. Для своего приложения добавьте в образ его модули и зависимости и измените путь импорта.

```bash
export QC_IMAGE=queuecumber:labels
export QC_BUILD=001
export QUEUECUMBER_BUILD="$QC_BUILD"
export QUEUECUMBER_APP=examples.labels:app
export QUEUECUMBER_POOLS='{"workflow":1,"async_io":2}'
docker build -t "$QC_IMAGE" .
docker run --rm --network "$QC_NETWORK" \
  -e QUEUECUMBER_APP -e QUEUECUMBER_BUILD -e QUEUECUMBER_LISTEN_DSN \
  "$QC_IMAGE" queuecumber db migrate
```

При развёртывании используйте неизменяемую ссылку на образ. После миграции [назначьте рабочую роль](production.md) и уберите данные владельца из окружения воркера. Шаблон использует одно прямое подключение для запросов и уведомлений. Для [PgBouncer](../guides/databases.md) отдельно переопределите строку подключения для запросов.

## Запустите две реплики

```bash
docker compose -p labels-a -f examples/deployment/compose/compose.yaml up -d --wait --scale worker=2
docker compose -p labels-a -f examples/deployment/compose/compose.yaml ps
```

Обе реплики должны перейти в состояние healthy. Порт остаётся внутри контейнеров. Проверьте одну реплику изнутри службы.

```bash
docker compose -p labels-a -f examples/deployment/compose/compose.yaml exec -T worker \
  python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8080/readyz').status)"
```

Подключите клиента к тому же журналу. Проверьте, что запуск завершился один раз, а очередь опустела. Если воркеры готовы, но простаивают, проверьте [активную сборку](../guides/deploy.md). Для каждой сборки используйте отдельное имя проекта Compose. После [завершения работы](shutdown.md) старой группы остановите только её проект.

Для запуска по требованию оставьте отдельный процесс наблюдения на хосте. Установите бинарник Queuecumber на хост. Передайте наблюдателю окружение Compose, `QC_BUILD` и `WATCH_DSN`, запустите `queuecumber watch labels-a --file examples/deployment/compose/compose.yaml` и проверьте `queuecumber watch labels-a --check-minimum 0` перед удалением последней реплики. При недоступности наблюдателя оставьте работающую реплику.

Для разового запуска добавьте `--once` в конец команды. Наблюдатель дождётся работы, выведет время обнаружения по часам PostgreSQL в `detected_at` и признак запуска воркера в `started`, затем завершится. Только постоянный наблюдатель продлевает десятисекундную регистрацию, которую проверяет `--check-minimum 0`.

Наблюдатель принимает один доверенный файл Compose через `--file` или `COMPOSE_FILE`. На хост можно скопировать только этот файл. Если хотя бы один воркер работает постоянно, наблюдатель не нужен.
