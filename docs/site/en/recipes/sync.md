# Synchronize a paginated supplier API

A supplier permits five requests per second per account, with a burst of two. Give every replica the same policy. Register the policy before the activity. The example expects an HTTPS endpoint that returns `{"count": 12, "next": "page-2"}` and an empty string in `next` on the last page. Replace the sample host with a trusted endpoint. Supply credentials from the worker environment.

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

Each attempt consumes a permit before dispatch. One activity reads one page. For two pages of 12 and 8 rows, expect 20 and two successful activities. Simulate a 503 on page two and check for a retry of that page. To import the rows, upsert them by supplier ID in the activity and return a small summary after commit. Use a provider snapshot or stable cursor if the collection can change between calls.

## Limit individual calls inside one activity

For multiple requests in one attempt, acquire a permit around each call. The first matching permit can reuse the admission charge for the same policy and key. Later calls spend additional permits. A synchronous handler uses `with ctx.rate_limit_sync("supplier", key=account)`. The async form below accepts a client function that you provide.

```python
async def fetch_many(ctx, account, urls, fetch):
    values = []
    for url in urls:
        async with ctx.rate_limit("supplier", key=account):
            values.append(await fetch(url))
    return values
```

Check [queue diagnostics](../guides/queues.md) for rate waits and keep retry budgets consistent with the provider's instructions.
