# HTTP API управления

Используйте этот API для интерфейса оператора. Для бизнес-транзакций подходит [Python-клиент](client.md). [Контракт OpenAPI](https://github.com/Sibuken/queuecumber/blob/master/contracts/openapi.yaml) описывает форматы запросов, права и коды ответов каждой операции.

## Откройте сессию и прочитайте заказы

Выполните JavaScript на HTTPS-странице [настроенного прокси](../deployment/access.md) с тем же origin, что у API. Прокси передаёт проверенное имя пользователя. Браузер управляет cookie `__Host-qc_session` с флагами Secure и HttpOnly. В локальном режиме замените `{}` в теле входа на `{token: code}` со свежим одноразовым кодом.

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
    body: JSON.stringify({})
});
const scope = new URLSearchParams({namespace: "cloud", tenant_id: "shop"});
const runs = "clusters/demo/runs";
const page = await api(runs + "?" + scope + "&limit=10");
console.table(page.items.map(({run_id, state}) => ({run_id, state})));
```

Успешный ответ содержит `items`, `as_of` и иногда `next_cursor`. Передайте этот токен в `cursor` со старыми фильтрами для следующей страницы. Параметр `limit` по умолчанию равен 50, допустимы значения от 1 до 200. Режим `view=roots` показывает корневые запуски. Для группы используйте `view=children&parent_run_id=…`, для всех запусков — `view=flat`. Запрос `GET /api/v1/session` возвращает текущую сессию, CSRF-токен и области доступа.

## Запросите отмену

Функции нужны права `runs.read` и `runs.cancel`. Учётная запись с правом чтения не сможет выполнить команду. Получите явное подтверждение и создайте ключ для каждого действия оператора, например через `crypto.randomUUID()`. При повторах сохраняйте ключ и запрос без изменений.

```javascript
async function requestCancel(runId, reason, key) {
    return api(runs + "/" + encodeURIComponent(runId) + "/cancel?" + scope, {
        method: "POST",
        headers: {
            "Content-Type": "application/json",
            "X-CSRF-Token": session.csrf,
            "Idempotency-Key": key
        },
        body: JSON.stringify({reason})
    });
}
```

При HTTP 202 ответ содержит `receipt_id`. Запрашивайте `GET /api/v1/clusters/demo/runs/{run_id}?namespace=cloud&tenant_id=shop` до закрытия запуска. После [запроса отмены](../guides/cancellation.md) часть работы может продолжаться. Для выхода выполните `await api("session", {method: "DELETE", headers: {"X-CSRF-Token": session.csrf}})`.

| Ответ | Что проверить |
| --- | --- |
| 400 | Параметры запроса, поля тела и формат ключа |
| 401 | Истекла сессия или код уже использован |
| 403 | Origin, заголовки прокси, CSRF и действующие права |
| 404 | Кластер, клиент, пространство имён и видимость объекта |
| 409 | Перед повтором уточните состояние и проверьте использование ключа |
