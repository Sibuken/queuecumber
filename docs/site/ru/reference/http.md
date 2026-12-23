# HTTP API управления

Используйте этот API для интерфейса оператора. Для бизнес-транзакций подходит [Python-клиент](client.md). [Контракт OpenAPI](https://github.com/Sibuken/queuecumber/blob/master/contracts/openapi.yaml) описывает форматы запросов, права и коды ответов каждой операции.

## Как запустить API отдельно от воркеров

Бинарник на Rust обслуживает HTTP API и потоки событий. Он проверяет сессию и права при каждом запросе и обновлении потока. Для просмотра входных данных, результатов и логов нужны отдельные разрешения, даже если пользователь видит список запусков.

Схемы workflow и сигналов сервер получает из приложения. Чтобы запустить реплику для мониторинга без интерпретатора Python, выгрузите каталог в окружении приложения. Подключите JSON-файл на сервере API в режиме только для чтения.

```bash
QUEUECUMBER_APP=examples.labels:app queuecumber catalog export > catalog.json
```

На сервере API настройте [доступ к сессиям и кластерам](configuration.md) и запустите бинарник.

```bash
QUEUECUMBER_CATALOG_FILE=/etc/queuecumber/catalog.json queuecumber ui
```

При изменении регистраций обновите файл и перезапустите API. На реплике для мониторинга исключите `runs.start` из разрешений кластера. Для новых ручных запусков на сервере API нужны соответствующая версия приложения и `queuecumber[postgres]`. Пользовательский обработчик записывает изменение в той же транзакции, что и запуск. При повторной отправке принятого запроса с исходным ключом сервер вернёт квитанцию без повторного вызова обработчика.

## Откройте сессию и прочитайте заказы

Выполните пример на [странице панели](../deployment/access.md). Получите `apiKey` из поля пароля, очистите поле и один раз обменяйте ключ на сессию. Браузер будет отправлять cookie с флагом `HttpOnly`. Для CLI и сервисов можно передавать `Authorization: Bearer <ключ>` при каждом запросе без cookie и CSRF-токена.

```javascript
async function api(path, options = {}) {
    const response = await fetch("/api/v1/" + path, {
        credentials: "same-origin", ...options
    });
    if (!response.ok) throw new Error(String(response.status));
    return response.json();
}

const session = await api("session", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({token: apiKey})
});
const scope = new URLSearchParams({namespace: "cloud", tenant_id: "shop"});
const runs = "clusters/demo/runs";
const page = await api(runs + "?" + scope + "&limit=10");
console.table(page.items.map(({run_id, state}) => ({run_id, state})));
```

Успешный ответ содержит `items`, `as_of` и иногда `next_cursor`. Передайте этот токен в `cursor` со старыми фильтрами для следующей страницы. Параметр `limit` по умолчанию равен 50, допустимы значения от 1 до 200. Режим `view=roots` показывает корневые запуски. Для группы используйте `view=children&parent_run_id=…`, для всех запусков — `view=flat`. Запрос `GET /api/v1/session` возвращает текущую сессию, CSRF-токен и области доступа. Подписанный курсор действует десять минут и привязан к ключу, маршруту и фильтрам.

## Найдите workflow в каталоге

Запрос `GET /api/v1/clusters/demo/workflows?namespace=cloud&tenant_id=shop&search=ship` находит доступные workflow, например `warehouse.shipment.v1`. Сервер ищет подстроку без учёта регистра до разбивки на страницы. Уберите `search`, чтобы получить весь доступный каталог. Перед [ручным запуском](../guides/start.md) проверьте поле `manual_start`.

## Запросите отмену

Функции нужны права `runs.read` и `runs.cancel`. Учётная запись с правом чтения не сможет выполнить команду. Получите явное подтверждение и создайте ключ для каждого действия оператора, например через `crypto.randomUUID()`. При повторах сохраняйте ключ и запрос без изменений.

```javascript
async function requestCancel(runId, key) {
    return api(runs + "/" + encodeURIComponent(runId) + "/cancel?" + scope, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "X-CSRF-Token": session.csrf,
            "Idempotency-Key": key
        },
        body: JSON.stringify({})
    });
}
```

При HTTP 202 ответ содержит `receipt_id`. Запрашивайте `GET /api/v1/clusters/demo/runs/{run_id}?namespace=cloud&tenant_id=shop` до закрытия запуска. После [запроса отмены](../guides/cancellation.md) часть работы может продолжаться. Для выхода выполните `await api("session", {method: "DELETE", headers: {"X-CSRF-Token": session.csrf}})`.

| Ответ | Что проверить |
| --- | --- |
| 400 | Параметры запроса, поля тела и формат ключа |
| 401 | Неверный ключ или истекла сессия |
| 403 | Origin, заголовки прокси, CSRF и действующие права |
| 404 | Кластер, клиент, пространство имён и видимость объекта |
| 409 | Перед повтором уточните состояние и проверьте использование ключа |

## Сводки панели

Для всех трёх GET-запросов используйте префикс `/api/v1/clusters/{cluster_id}` и параметр запроса `namespace`.

| Путь | Дополнительные параметры | Права и результат |
| --- | --- | --- |
| `/attention` | `tenant_id` | `runs.read`. Подсчёт ограничен сотней записей. Закрытые категории отсутствуют в ответе. |
| `/capacity` | Нет | Нужны оба права, `workers.read` и `queues.read`. Текущие показатели по очередям и пулам. |
| `/schedule-preview` | `tenant_id`, `zone` и один из параметров `cron`, `interval_ms`, `at` | `schedules.write`. Возвращает плановые даты без создания расписания. |
