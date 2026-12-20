# Queuecumber

[English documentation](https://sibuken.github.io/queuecumber/en/index.html) · [Документация на русском](https://sibuken.github.io/queuecumber/ru/index.html) · [Сборка сайта](docs/README.md)

Queuecumber выполняет Python workflow с журналом в PostgreSQL. Rust-воркер управляет выдачей, арендой попыток и дочерними процессами Python. Состояние этапов и результаты проверок собраны в [журнале](spec/PROGRESS.md).

## Пакет Python

[Python SDK](python/README.md) предназначен для CPython 3.14. В wheel включены исполнители, миграции PostgreSQL, OpenAPI и клиентский outbox. Для исполнения процессов нужен отдельный Rust-воркер. [Порядок сборки и публикации в PyPI](docs/runbooks/pypi.md).

## Примеры

Начните с [одного workflow без инфраструктуры](examples/hello/basic.py). В [каталоге примеров](examples/README.ru.md) есть повторы, сигналы, обработка заказов с FastAPI и SQLAlchemy, переход с Prefect и сравнение задержек через HTTP. [English examples](examples/README.md).

```sh
uv run --locked python -m examples.hello.basic
```

## Разработка

Для локальной разработки нужны Python 3.14, uv, Rust из rust-toolchain.toml и Docker Compose. Выполняйте команды из корня репозитория.

```sh
uv sync --locked
make lint
make check-locks
make check-package
uv run --locked pytest --collect-only -q
```

Команда `make format` применяет форматирование Python, сортировку импортов Ruff и rustfmt. После изменения pyproject.toml запустите `make locks`. Источник версий Python — uv.lock. Файлы requirements.lock и deploy/runtime.lock генерируются для pip с хешами. Второй файл содержит только зависимости приложения. Проверки с PostgreSQL выполняются через отдельные цели make verify-NNN.

| Каталог | Назначение |
| --- | --- |
| [python/queuecumber](python/queuecumber) | Python SDK, исполнители и обработчики API |
| [crates/queuecumber](crates/queuecumber) | Rust-бинарник, планировщик, IPC и HTTP |
| [migrations](migrations) и [spec/contracts](spec/contracts) | PostgreSQL, OpenAPI и Protobuf |
| [examples](examples/README.ru.md) | Примеры SDK, приложения и стенды |
| [tests](tests) и [bench](bench) | Приёмка по областям, общие функции проверок и измерения |
| [ui](ui) и [deploy](deploy) | Панель и комплекты развёртывания |

Сборка Docker по умолчанию содержит release-бинарник и зависимости приложения. Для проверок Compose собирает цель test. Для собственного приложения установите его в образ и задайте `QUEUECUMBER_APP=myapp.workflows:app` одинаково мигратору, API и воркерам. Значение выбирается из доверенной конфигурации запуска.

## 001 · Восстановление

Из корня с Docker Compose v2 или новее, Python 3.14 и Make выполните

```sh
make verify-001
```

Первая сборка загружает образы, зависимости Cargo и Python. Каждый прогон получает отдельное имя Compose. Хост управляет удалением A, контейнеры не получают сокет Docker. Стенд включает PostgreSQL 15, PgBouncer в режиме transaction, имитатор облака и две реплики Rust с прогретыми процессами Python. Слушатель каждого воркера подключается напрямую к PostgreSQL. База и одноразовые диски удаляются после проверки.

Результаты сохраняются в `reports/qc*/`. В `commands.log` записаны команды и проверки, в `*.json` находятся события, попытки, владельцы и независимые счётчики. Файлы `*-a.log` и `*-b.log` содержат выдачу и подтверждения.

| Опыт | Проверка |
| --- | --- |
| timer | Rollback приложения, затем успешный старт и удаление A между постановкой и срабатыванием таймера |
| suppress | Подавление уведомлений A при живой подписке |
| commit | Потеря подтверждения после commit результата s1 и повтор записи |
| before | Отказ до отправки задания в Python |
| safe | Потеря A после создания, повтор с тем же ключом |
| review | Потеря A без ключа, NEEDS_REVIEW и повтор решения оператора |

Для разработки с локальными Rust 1.100.0 и Python 3.14 установите зависимости из `requirements.lock`. Для изменения IPC из корня выполните

```sh
protoc -I spec/contracts --pyi_out=python/queuecumber --descriptor_set_out=/tmp/executor.pb executor.proto
python tools/generate.py /tmp/executor.pb
```

[Пример приложения](examples/snapshot/__init__.py) и [журнал проверок](spec/PROGRESS.md). В стенде фиксированный каталог cloud, доверенный прикладной код, тестовая роль PostgreSQL и по одному слоту workflow и async_io на реплику. Данные и права этого стенда предназначены только для локальных испытаний.

## 002 · Процессы и смена сборки

`make verify-002` поднимает ещё один изолированный стенд. Общая сеть связывает два разных Compose-проекта воркеров с PostgreSQL 15 и PgBouncer. Проверки останавливают пулер, принудительно завершают дочерние процессы, блокируют event loop, проверяют смену поколения и два вида остановки. Нужен Linux внутри контейнеров. Команда сохраняет журнал, снимок сессий и измерения в `reports/qc*/measurements.json` и соседних файлах.

Образ содержит [пример приложения](examples/lab/runtime.py). Для него мигратор и обе реплики используют `QUEUECUMBER_APP=runtime`. Мигратор `queuecumber db migrate` выполняется до запуска `queuecumber worker start`. У каждой сборки свой `QUEUECUMBER_BUILD`. Для плановой замены прогрейте целевую сборку с тем же каталогом и дождитесь HTTP 200 на `/readyz`. С версии 005 для переключения нужен [API управления](#control) и доступ ко всему пространству. В примере функция qc_code выдаёт новый одноразовый код в stdin для каждой команды.

```sh
qc_code | queuecumber deployment activate cloud --build-id b --expected-generation 3 \
  --cluster demo --namespace cloud --token-stdin --reason rollout --idempotency-key rollout-b
qc_code | queuecumber worker drain "$SESSION_ID" --expected-generation 4 \
  --cluster demo --namespace cloud --token-stdin --reason rollout --idempotency-key "drain-$SESSION_ID"
```

В примере текущее поколение 3. При успешной активации CLI возвращает документ с generation, равным 4. Повтор с исходным ключом и теми же аргументами возвращает прежний результат. Сессии предыдущей сборки автоматически переходят в `DRAINING`. Команда `worker drain` также работает для отдельной сессии. Перед плановым удалением дождитесь `DRAINED` в журнале или `queuecumber.worker_sessions.mode`. Таймер предупреждения не завершает работающую activity.

| Параметр | Значение |
| --- | --- |
| `QUEUECUMBER_POOLS` | Число прогретых процессов по пулам в JSON. В [стенде](tests/runtime/worker.yaml) всего пять процессов с одним слотом на процесс. Для каждого используемого пула по умолчанию запускается один процесс |
| `QUEUECUMBER_HTTP` | Адрес проб, по умолчанию `127.0.0.1:8080`. Маршруты `/startupz`, `/livez`, `/readyz`, `/metrics` доступны без аутентификации. Не открывайте их в публичную сеть |
| `QUEUECUMBER_DRAIN_WARN_MS` | Период до предупреждения о долгом drain, по умолчанию 300000 мс |
| `QUEUECUMBER_TERMINATION_MS` | Бюджет остановки после SIGTERM, по умолчанию 50000 мс. Он должен укладываться во время остановки контейнера |

Асинхронные activity по умолчанию используют `async_io`, синхронные используют `isolated`. Для блокирующих операций укажите `pool="blocking_io"` у синхронной функции. Для отдельного процесса с асинхронным обработчиком доступен `pool="isolated"`. Один хук `@app.lifespan` передаёт объект через `ctx.resources`, несколько хуков передают кортеж в порядке регистрации. Освобождение идёт в обратном порядке. [Решения по изоляции и перезапускам](docs/adr/002-runtime.md).

## 003 · Семантика workflow

`make verify-003` запускает [корпус историй](tests/replay), [проверки PostgreSQL и процессов](tests/workflow/test_flow.py) и опыт удаления воркера с диском во время повтора. В каталоге прогона сохраняются `commands.log`, `results.xml`, логи воркеров и `switch.json` со счётчиками отдельного HTTP-имитатора. Для примеров [групповой обработки](examples/vm_batch/__init__.py) установите `QUEUECUMBER_APP=batch` перед миграцией и запуском воркеров в отдельной тестовой БД.

Пример постановки через настроенный `Client` и получения отчёта

```python
from examples.vm_batch import batch

handle = await client.start(batch, ["ok", "bad"], idempotency_key="order-1")
report = await handle.result(timeout=30)
summary = await client.summary(handle.run_id)
```

- `ctx.gather` сохраняет порядок входа. У каждой позиции есть своя история и `run_id`. Окно действует внутри одной группы. При отмене родителя запущенные ветви продолжают работу. Для получения идентификаторов дочерних запусков из workflow используйте `ctx.spawn` и `handle.run_id`.
- `ctx.defer` регистрирует действие с политикой `STOP` по умолчанию. При ошибке действия проверьте `runs.closing`, `steps`, `compensations` и журнал. После устранения причины вызовите `client.resume(run_id, step=..., revision=..., reason=..., decision=...)` с UUID решения. `CONTINUE` подходит для независимых действий. Неизвестный результат требует отдельной сверки.
- `queue_timeout`, `workflow_timeout`, `attempt_timeout`, `heartbeat_timeout` и `request_ttl` задаются в секундах. Срок выполнения начинается при первом захвате. Для контроля прогресса используйте `await ctx.heartbeat()` или `ctx.heartbeat_sync()`. Таймаут ожидания ответа клиента не отменяет работу.
- Объединение активных запусков включается через `@app.workflow(deduplication_key=...)`. В приложении передайте в `Client` функцию `authorize(namespace, tenant, action, target)`. Без неё предполагается доверенный вызывающий код с доступом ко всему своему проекту.
- Для закрытой неудачной позиции используйте `client.rerun(run_id, idempotency_key=..., reason=...)`. Вариант `failed_only=True` поддерживает группы, в которых вход родителя равен упорядоченному списку входов детей. Итоговый статус группы определяет workflow. Отчёт и сводка исходной группы сохраняются.

[Устройство журнала и ограничения проверки](docs/adr/003-workflow.md).

## 004 · Планировщик и распределённые ограничения

`make verify-004` проверяет выдачу команд на PostgreSQL 15, три процесса Rust с пулами Python, переключение ревизии, отказ PgBouncer и календарные гонки. В `reports/qc*/` сохраняются `commands.log`, `results.xml`, `worker.log`, `outage.json` и журнал Compose. [Примеры SDK](examples/scheduler/__init__.py) используют `QUEUECUMBER_APP=scheduler`. Для этого каталога нужна отдельная тестовая БД. [Решения и границы профиля](docs/adr/004-scheduling.md).

### Выдача работы

- Назначьте обработчику `queue="gpu"` и задайте соответствующему процессу Rust `QUEUECUMBER_QUEUE=gpu`. По умолчанию используется `default`. До переключения ревизии прогрейте все используемые сочетания очереди и пула. Представление `queuecumber.routes` сохраняется при нуле реплик. В `queuecumber.waiting_commands` видны очередь и причина ожидания.
- Укажите `priority="high"`, `"normal"` или `"low"`. Веса в этом профиле равны 8, 3 и 1. Внутри класса параметр `fairness_key=lambda req: req.project` включает чередование ключей. Пустые классы пропускаются.
- Для квоты задайте `concurrency_key=lambda req: req.project`, `concurrency_limit=10` и при необходимости общее `limit_name`. Окно `ctx.gather(..., concurrency=6)` ограничивает число активных детей одной группы. Сверка сохраняет место в обоих ограничениях.
- Для взаимного исключения задайте `lock_key=lambda req: req.disk`. По умолчанию конфликт отклоняет заявку. При `lock_mode="WAIT"` более поздняя заявка ждёт. В ключи общего пространства включайте идентификаторы проекта или инсталляции, когда имена ресурсов могут совпадать.

### Общий бюджет внешних вызовов

```python
app.rate_policy("nova", rate=10, burst=3)


@app.activity(
    name="cloud.read.v1", rate_policy="nova", rate_key=lambda req: req.project
)
async def read(ctx: ActivityContext, req: Request) -> str:
    async with ctx.rate_limit("nova", key=req.project):
        return await ctx.resources.read(req.disk)
```

Скорость задаётся в допусках за секунду, начальная ёмкость по умолчанию равна одному допуску. Первый блок с той же парой политики и ключа использует допуск старта. Последующие вызовы расходуют новые допуски. В синхронном обработчике используйте `with ctx.rate_limit_sync("nova", key=req.project)`. При недоступной БД выдача приостанавливается в пределах срока попытки.

### Расписания

Используйте один источник определения для каждого имени. Здесь `normal` — обработчик из примера планировщика, `client` работает в проекте `t`.

```python
app.schedule(
    "daily", normal, "report", tenant="t", cron="0 9 * * 1-5", zone="Europe/Moscow"
)
await client.schedule("refresh", normal, "refresh", interval=300)
await client.pause_schedule("daily")
await client.pause_schedule("daily", False)
```

Публикация определений из кода выполняется при миграции с заданным `QUEUECUMBER_BUILD`. Новая сборка получает право обновить расписания при активации. Через SDK оператор может менять свои определения и приостанавливать расписания обоих источников. Для однократного запуска передайте `at` с часовым поясом. Интервалы указаны в секундах. Пересечение по умолчанию оставляет последний ожидающий момент. Для обработки нескольких пропусков используйте `misfire="CATCH_UP", catch_up=3, overlap="PARALLEL"`.

<a id="control"></a>
## 005 · Управление

`make verify-005` запускает отдельный Compose-проект с PostgreSQL 15, двумя кластерами исполнения, общей базой идентификации, двумя репликами API и имитаторами облака и webhook. Результаты остаются в `reports/qc*/results.xml` и `commands.log`. [Матрица команд](spec/contracts/management.md), [OpenAPI](spec/contracts/openapi.yaml), [решения и ограничения](docs/adr/005-control.md).

### Локальная настройка

Запускайте команды из корня проекта в образе с установленными зависимостями. Задайте DSN прямого подключения к PostgreSQL в `QUEUECUMBER_LISTEN_DSN`. Выполните `queuecumber db migrate` в каждой технической базе Queuecumber, включая базу идентификации. Бизнес-БД получает только [таблицу outbox](#отдельная-бизнес-бд). Для локального примера достаточно одной базы.

```sh
export QC_AUTH="$QUEUECUMBER_LISTEN_DSN"
export QUEUECUMBER_CLUSTERS='{"demo":{"dsn_env":"QUEUECUMBER_LISTEN_DSN","permissions":["clusters.read","runs.read","catalog.read","runs.start","deployments.activate","workers.drain"]}}'
queuecumber ui
```

По умолчанию API слушает 127.0.0.1 на порту 8170. Для другого порта задайте `QUEUECUMBER_UI_PORT`, точный `QUEUECUMBER_ORIGIN` и адрес клиента `QUEUECUMBER_API`. Во встроенном режиме задайте `QUEUECUMBER_EMBED_UI=1` при запуске `queuecumber worker start`. Пробы остаются на отдельном порту.

Администратор выдаёт разрешения в QC_AUTH. Для примеров ниже используются два независимых разрешения. Строка с пустым арендатором даёт права на инфраструктуру пространства и нужна только для примеров переключения из 002.

```sql
insert into queuecumber.grants values
 ('local','demo','cloud','project-1','{clusters.read,runs.read,catalog.read,runs.start}','{cloud.prepare_snapshot.v1}'),
 ('local','demo','cloud','','{deployments.activate,workers.drain}','{}');
```

В другом терминале того же окружения можно выполнить команду от локального оператора. Функция выдачи кода требует административного доступа к QC_AUTH и используется только на стенде. Срок кода 60 секунд, сессии 30 минут. Запускайте функцию только с передачей вывода в stdin клиента.

```sh
qc_code() {
  python - <<'PY'
import hashlib, os, psycopg, secrets
token = secrets.token_urlsafe(32)
with psycopg.connect(os.environ["QC_AUTH"]) as conn:
    conn.execute("insert into queuecumber.login_codes(digest,subject) values(%s,'local')",
                 (hashlib.sha256(token.encode()).digest(),))
print(token)
PY
}
qc_code | queuecumber workflow list --cluster demo --namespace cloud --tenant project-1 --token-stdin --json
{ qc_code; printf '%s\n' '{"volume_id":"vol-17"}'; } | queuecumber run start cloud.prepare_snapshot.v1 \
  --workflow-version 1 --cluster demo --namespace cloud --tenant project-1 --input-file - \
  --token-stdin --idempotency-key restore-172 --reason 'Проверка восстановления' --json
```

CLI хранит сессию в памяти процесса. Для нескольких команд передайте в `queuecumber auth login --token-stdin` код первой строкой, затем по одному JSON-массиву аргументов на строку, например `["auth","status"]` и `["auth","logout"]`. Для чтения JSON тела в такой сессии указывайте путь к файлу. При потере ответа повторяйте запрос с тем же ключом и телом.

### Сетевой режим и уведомления

Для сети требуется закрытый loopback upstream и прокси с TLS и OIDC на этом же хосте. Настройте внешний HTTPS origin и `QUEUECUMBER_PROXY_SECRET` длиной от 32 символов через хранилище секретов. Прокси должен удалять входящие заголовки авторизации, идентификации и пересылки, проверять OIDC и сам выставлять `X-QC-Subject` и `X-QC-Proxy` с общим секретом. В этом режиме вход выполняется пустым JSON-объектом через прокси. Каждый запрос сверяет субъекта с сессией. Прямой вход по коду отключён.

Уведомления выключены по умолчанию. Для включения администратор задаёт `QUEUECUMBER_WEBHOOKS` в формате `{"demo":{"ops":"https://hooks.example.org/queuecumber"}}` и добавляет строку `('cloud','project-1','ops')` в `queuecumber.destinations` целевого кластера. Разрешены HTTPS и HTTP на 127.0.0.1 для тестового приёмника. Отправляются идентификаторы кластера и события, вид события и счётчик. Получатель должен учитывать повторы по event_id. После трёх неудачных отправок состояние exhausted видно через `notification list`.

## 006 · Панель и диагностика

Для сборки нужны Node.js 26.13.1 и npm 11.20.0. Для полной проверки нужны также Docker и браузеры Playwright. Из корня репозитория выполните

```sh
cd ui
npm ci
npm audit --audit-level=critical
npm run types
npm run check
npm test
npm run build
npx playwright install chromium --only-shell
npx playwright install firefox
cd ..
make verify-006
```

Проверка заново собирает панель. Снимки обеих тем, сетевые журналы браузеров и результаты pytest лежат в `reports/qc*/`. Для установки возьмите SHA-256 файла `bundle.json` конкретной сборки из доверенного источника, например из защищённого журнала CI отдельно от скачанного архива. Передайте его в `TRUSTED_MANIFEST_SHA256`.

```sh
python3 tools/publish_ui.py ui/dist /srv/queuecumber/panel "$TRUSTED_MANIFEST_SHA256"
export QUEUECUMBER_UI_DIR=/srv/queuecumber/panel
queuecumber ui
```

Предварительно выполните миграции и настройте доступ по разделу [005](#control). Откройте http://127.0.0.1:8170 и введите одноразовый код из `qc_code`. Для выбора области нужен хотя бы один проект с правом `runs.read`. В Docker смонтируйте весь каталог панели только для чтения и укажите в `QUEUECUMBER_UI_DIR` путь внутри контейнера. Node.js серверу не нужен.

Установщик проверяет версию API, пути и контрольные суммы, затем атомарно заменяет файл `current` в той же файловой системе. Для критического обновления добавьте к команде установки `--critical`. Понадобятся psycopg и `QC_AUTH`. Команда удаляет все сессии из базы идентификации. После сбоя проверьте и активный комплект, и отзыв сессий, поскольку файловая система и PostgreSQL не имеют общей транзакции. [Решения и откат](docs/adr/006-observability.md).

### Диагностика исполнителя

Внутри обработчика используйте `from queuecumber.diagnostics import log` и `log("Начата подготовка")`. Не передавайте секреты. Маскирование известных полей не гарантирует очистки произвольного текста. Обычный `print` не проходит через буфер панели.

Для отправки трасс задайте исполнителю `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=https://collector.example.org/v1/traces` с поддержкой OTLP/HTTP JSON. Для локального теста допустим HTTP на 127.0.0.1. Чтобы включить ссылки в панели, задайте API шаблоны `QUEUECUMBER_TRACE_URL=https://trace.example.org/{id}` и `QUEUECUMBER_LOGS_URL=https://logs.example.org/{id}`. Добавьте соответствующие права `traces.read` и `logs.read` в конфигурацию кластера и назначения пользователя.

### Хранение

Монитор собирает метрики каждые две секунды и примерно раз в минуту вызывает `queuecumber.cleanup(now(),32)`. Сроки меняются в единственной строке `queuecumber.retention`. По умолчанию для истории FAILED и TIMED_OUT действует срок 30 дней, для прочих закрытых запусков 7 дней, для логов 3 дня, аудита 365 дней и квитанций 90 дней. Ключи запросов имеют собственный `expires_at`. Очистка истории и графа сохраняет шаги, попытки, входы и результаты для восстановления и повторного запуска. Для полного удаления данных проекта нужна отдельная процедура.

## 007 · Поставка PostgreSQL

[Установка, обновление и откат](docs/runbooks/release.md) · [Резервирование и восстановление](docs/runbooks/restore.md) · [Методика проверки](docs/adr/007-release.md)

Для приёмки нужны Docker с Compose, Python 3.14 в `.venv` с зависимостями из `requirements.lock`, kubectl и kind v0.30.0 в PATH, а также инструменты 006. Заранее загрузите `docker pull kindest/node:v1.34.0`. Используются одноразовые PostgreSQL 15, частные сети и собственный kubeconfig. Выполняйте `make verify-007` на выделенном хосте. Команда включает шестичасовой тест, серии на 1, 2, 4 и 8 репликах, регрессии 001–006, две 15-минутные операции, аварии, измерение панели и двадцать потерь воркера. Отведите запас времени сверх шести часов.

| Команда | Что проверяет |
| --- | --- |
| `make test-compose`, `make test-k8s` | Смена сборок без обрыва длинной операции |
| `make bench-cold` | Холодный старт Compose с нуля, по пять пробуждений для таймера, повтора, расписания и истечения аренды |
| `make test-adapters` | Пробуждение Compose, доставка между двумя БД |
| `make test-restore` | [Сверка логической копии и восстановление незавершённых операций](docs/runbooks/restore.md) |
| `make test-pitr` | [Восстановление PostgreSQL 15 по WAL на момент времени](docs/runbooks/restore.md) |
| `make test-faults` | Изоляция A, остановка БД, восстановление и отказ сбора логов |
| `make test-supply` | Перечень зависимостей и реакция на тестовый критический отчёт |
| `make bench-smoke` | Короткая отладка генератора |
| `make bench`, `make soak` | Масштабирование, всплеск и длительная нагрузка |
| `make test-observers`, `make test-recovery-latency` | Задержка панели после сборки 006 и время восстановления |

При отдельном запуске стенда выводится каталог `reports/qc…`. При общей проверке `make verify-007` стенды этапа 007 записывают результаты в подкаталоги `reports/verify-007-<id>/`. Сохраняйте журналы и CSV отдельно от общедоступных артефактов. Они содержат входные данные стенда. Собранный список компонентов находится в `reports/inventory.json`. Проверки RustSec, pip-audit, npm audit и Trivy настроены в GitHub Actions. Для публикации требуйте успешных проверок поставки и регрессий.

### Контракт хранилища и доставки

`make test-backends` создаёт отдельный проект Compose и запускает общие сценарии AC-801. Сейчас доступен PostgreSQL 15. В `reports/qc…/capabilities.json` записаны транспорт, ограничения и возможность использовать транзакцию SQLAlchemy, в `results.xml` сохраняется результат каждого сценария.

Уведомления LISTEN/NOTIFY могут потеряться, пока воркер выключен. Проверка оставляет готовое продолжение в БД, перезапускает воркер и дважды отправляет уведомление после завершения. В истории должен остаться один принятый итог. Остальные сценарии проверяют потерю аренды, сверку неизвестного исхода, лимит параллелизма и видимость старта после commit или rollback.

### Сводка испытаний

Команда `make verify-007` автоматически собирает сводку. Путь к каталогу печатается перед первым шагом. В `steps.json` записаны время начала и завершения каждого шага в UTC, код возврата и подкаталог стенда. У выполняющегося шага поле `exit_code` равно `null`. При первой ошибке выполнение останавливается. В `summary.md` сохраняются таблица шагов и доступные измерения. При жёстком прерывании процесса смотрите последний записанный шаг в `steps.json`.

| Статус | Значение |
|---|---|
| `running` | Проверка началась и итог ещё не записан |
| `passed` | Все шаги прошли, отчёт полный. Просмотрите отклонения от ориентиров перед приёмкой |
| `incomplete` | Шаги завершились успешно, отсутствуют обязательные измерения или различаются версии |
| `failed` | Шаг завершился с ошибкой или данные противоречат друг другу |

При `failed` и `incomplete` команда возвращает ненулевой код. В сводку включаются только пять каталогов измерений текущего запуска. Для повторной сборки без запуска Docker используйте команду ниже, подставив путь из вывода `make verify-007`.

```sh
ROOT='reports/verify-007-<id>'
.venv/bin/python -m bench.report --strict "$ROOT/soak" "$ROOT/bench" "$ROOT/test-observers" "$ROOT/test-recovery-latency" "$ROOT/bench-cold" > "$ROOT/measurements.md"
```

Для предварительного отчёта достаточно каталога текущего опыта. Команда читает файлы без подключения к стенду. Для полной сводки передайте каталоги `soak`, `bench`, `test-observers`, `test-recovery-latency` и `bench-cold` одного прогона.

```sh
.venv/bin/python -m bench.report "$SOAK_DIR" > reports/partial.md
.venv/bin/python -m bench.report --strict "$SOAK_DIR" "$BENCH_DIR" "$OBSERVERS_DIR" "$RECOVERY_DIR" "$COLD_DIR" > reports/summary.md
```

Переменные в примере указывают на каталоги `reports/qc…`, напечатанные соответствующими командами. Режим `--strict` возвращает код 1 при неполных измерениях или разных версиях. При противоречии в данных команда завершается с кодом 2 даже без `--strict`. Превышения предварительных целевых задержек выводятся отдельно.

Для каждого профиля отчёт пересчитывает p50, p95 и p99 по `samples.jsonl` и `timers.jsonl`, сверяет идентификаторы с `runs.csv` и проверяет единственный старт и успешный итог по `history.csv`. Стенд выгружает CSV при завершении. До этого в отчёте будет пометка о недостающем снимке. Сохраняйте файлы каждого стенда вместе в исходном каталоге. Для решения о приёмке сверьте журнал, исходные данные и результаты тестов.

### Отдельная бизнес-БД

Рекомендуемая схема для приложения — две базы PostgreSQL. Храните заказы и единственную дополнительную таблицу `qc_starts` в клиентской БД. Очередь, историю, таймеры, попытки и остальные служебные таблицы храните в отдельной БД Queuecumber. Оба подключения могут вести на один сервер PostgreSQL с разными именами БД.

| Процесс | Переменные окружения | Назначение |
|---|---|---|
| `queuecumber db migrate` | `QUEUECUMBER_LISTEN_DSN`, `QUEUECUMBER_APP` | Установить схему и опубликовать каталог в технической БД |
| `queuecumber outbox migrate` | `QUEUECUMBER_OUTBOX_DSN` | Установить [qc_starts и индекс](deploy/application.sql) в клиентской БД |
| `queuecumber outbox relay --watch` | `QUEUECUMBER_OUTBOX_DSN`, `QUEUECUMBER_DSN` | Читать заявки в клиентской БД и передавать их в техническую |
| `queuecumber outbox status` | `QUEUECUMBER_OUTBOX_DSN` | Вывести pending, review, lag_seconds в JSON |

Установщик outbox отклоняет подключение к БД со схемой `queuecumber`. Все роли клиентской БД должны видеть одну таблицу через свой search_path. Воркерам не требуется доступ к outbox. Передавайте секреты только тем процессам, которым они нужны. Команды outbox также доступны через `python -m queuecumber.outbox` с установленным SDK. Без `--watch` relay обрабатывает один пакет. Длительный процесс запускайте под супервизором с перезапуском при сбое подключения.

Вызовите `await enqueue(session, client, workflow, request, key=order_id)` из `queuecumber.outbox` в одной транзакции AsyncSession с прикладной записью. Ключ стабилен для одного намерения. Клиент проверяет область, разрешения, регистрацию и тип входа. Приложение само фиксирует или откатывает транзакцию.

Отдельный процесс вызывает `relay(source, target, limit=32)` с двумя независимыми подключениями psycopg в autocommit. Вызывающая сторона задаёт таймаут подключения, отслеживает доступность и переоткрывает оборванное соединение. В случае пустой очереди делайте паузу. Опрос `metrics(source)` возвращает pending, review, lag_seconds. Источник хранит run_id в accepted только после фиксации старта в целевой БД. Общей транзакции двух БД нет. После сбоя один и тот же запрос может быть отправлен повторно.

Окно доставки 24 часа, срок действия ключа 48 часов. Попытки используют нарастающую задержку до 300 секунд. При review сверьте namespace, tenant, workflow и request_key с request_keys и журналом получателя. Проверьте прежний run_id до принятия ручного решения. Не создавайте другой ключ автоматически. Таблица qc_starts не связана с webhook-уведомлениями.
