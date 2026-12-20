# Синхронизация с постраничным API поставщика

Поставщик допускает пять запросов в секунду на аккаунт с кратковременным запасом в два запроса. Задайте общую политику для всех реплик. Зарегистрируйте её до activity. Пример ожидает HTTPS-ответ `{"count": 12, "next": "page-2"}` и пустую строку в `next` на последней странице. Замените учебный адрес доверенным адресом поставщика. Передавайте реквизиты доступа из окружения воркера.

```python
import json
import os
from dataclasses import dataclass
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from queuecumber import ActivityError, App, RetryPolicy, TemporaryFailure

app = App("cloud")
app.rate_policy("supplier", rate=5, burst=2)


@dataclass(frozen=True)
class Page:
    account: str
    cursor: str


@dataclass(frozen=True)
class Batch:
    count: int
    next_cursor: str


@app.activity(
    name="supplier.page.v1",
    pool="blocking_io",
    rate_policy="supplier",
    rate_key=lambda page: page.account,
    idempotent=True,
    retry=RetryPolicy(max_attempts=3, jitter="full"),
    attempt_timeout=20,
)
def read_page(page: Page) -> Batch:
    query = urlencode({"account": page.account, "cursor": page.cursor})
    request = Request("https://supplier.example.org/items?" + query)
    request.add_header("Authorization", "Bearer " + os.environ["SUPPLIER_TOKEN"])
    try:
        with urlopen(request, timeout=5) as response:
            data = json.load(response)
    except HTTPError as exc:
        if exc.code in (429, 502, 503, 504):
            raise TemporaryFailure() from exc
        raise ActivityError("SUPPLIER_REJECTED") from exc
    except (URLError, TimeoutError) as exc:
        raise TemporaryFailure() from exc
    return Batch(data["count"], data["next"])


@app.workflow(name="supplier.scan.v1")
async def scan(account: str) -> int:
    cursor = ""
    total = 0
    for _ in range(100):
        batch = await read_page(Page(account, cursor))
        total += batch.count
        if not batch.next_cursor:
            return total
        if batch.next_cursor == cursor:
            raise ValueError("Repeated cursor")
        cursor = batch.next_cursor
    raise ValueError("Page limit")
```

Каждая попытка получает разрешение до запуска. Одна activity читает одну страницу. Для страниц из 12 и 8 строк ожидайте итог 20 и две успешные activity. Имитируйте 503 на второй странице и проверьте повтор этой страницы. Для импорта обновляйте строки по ID поставщика внутри activity и после коммита возвращайте короткую сводку. Если данные могут меняться между вызовами, используйте снимок или стабильный курсор поставщика.

## Ограничьте отдельные вызовы внутри одной activity

Если одна попытка делает несколько запросов, получайте разрешение для каждого вызова. Первое разрешение с той же политикой и ключом может использовать уже списанный при допуске токен. Следующие требуют новых токенов. Синхронный обработчик использует `with ctx.rate_limit_sync("supplier", key=account)`. В асинхронный вариант ниже передайте функцию своего клиента.

```python
async def fetch_many(ctx, account, urls, fetch):
    values = []
    for url in urls:
        async with ctx.rate_limit("supplier", key=account):
            values.append(await fetch(url))
    return values
```

Проверяйте задержки по частоте в [диагностике очереди](../guides/queues.md). Согласуйте политику повторов с правилами провайдера.
