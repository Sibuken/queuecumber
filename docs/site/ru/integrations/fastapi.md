# Приём заказов через FastAPI

Покупатель заказал 11 единиц товара. В коробку помещается 10. API сразу возвращает ссылку на заказ, а воркер готовит упаковочный лист на две коробки. API и воркер используют [разные базы данных](../guides/databases.md).

## 1. Запустите приложение

Откройте [код API, workflow и таблиц](../examples/orders.md). В корне репозитория запустите пример с Python 3.14, uv и Docker Compose v2. Оставьте терминал открытым.

```bash
uv run --project examples --locked python -m examples.stack orders
```

Откройте ссылку на Swagger из терминала. Во втором окне задайте `BASE` с тем же адресом без `/docs`. Подставьте порт из вывода программы.

```bash
BASE=http://127.0.0.1:8000
curl -i "$BASE/orders" -H 'Content-Type: application/json' -d '{"order_id":"BOX-17","units":11}'
curl "$BASE/orders/BOX-17"
```

## 2. Проверьте доставку и результат

POST вернёт `202` и `status_url`. Повторяйте GET, пока в `boxes` не появится 2. Для неизвестного заказа API вернёт `404`.

| Ответ | Что произошло |
| --- | --- |
| `pending` | Заказ и запрос на запуск записаны одной транзакцией. Доставка ещё не подтверждена. |
| `accepted` и `boxes: null` | Relay записал идентификатор запуска. Упаковочного листа ещё нет. |
| `accepted` и `boxes: 2` | У заказа появился упаковочный лист. По идентификатору запуска можно открыть полную историю. |
| `review` | Перед повторной отправкой [проверьте доставку и внешние операции](../guides/recovery.md). |

Повторите POST. По той же ссылке должен открыться тот же лист. Измените `units` на 12, сохранив номер заказа. API вернёт `409`, исходный заказ останется без изменений.

## 3. Проследите ход транзакции

В [api.py](https://github.com/Sibuken/queuecumber/blob/master/examples/fastapi_sqlalchemy/api.py) приложение создаёт один движок SQLAlchemy в lifespan FastAPI и закрывает его при остановке. У каждого запроса своя сессия. Обработчик проверяет входные данные, добавляет заказ или сверяет количество, затем вызывает `enqueue` до фиксации транзакции. При исключении обе записи откатываются.

В [workflows.py](https://github.com/Sibuken/queuecumber/blob/master/examples/fastapi_sqlalchemy/workflows.py) число коробок вычисляется по формуле `(units + 9) // 10`. Уникальный номер заказа защищает лист от дублей при повторе activity. GET читает данные из базы приложения. Браузеру не нужен доступ к журналу.

Нажмите Ctrl+C в первом терминале, чтобы удалить обе временные базы. Перед подключением клиентов добавьте аутентификацию и проверку доступа к каждому заказу. Вынесите создание таблиц в миграции. Дальше изучите [SQLAlchemy](sqlalchemy.md), [Redis](redis.md) или [подготовку к эксплуатации](../deployment/production.md).

## Прямой запуск из обработчика HTTP

Если клиент запрашивает только этикетку, API может сразу вернуть идентификатор запуска. Этот вариант использует журнал и [обработчики этикеток](../tutorial/first-workflow.md). Выполняйте пример в доверенном локальном окружении с воркером для `examples.labels:app`. Установите FastAPI и uvicorn рядом с SDK. Сохраните код в `label_api.py` в корне репозитория.

```python
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    journal_url: SecretStr = SecretStr(os.environ["JOURNAL_URL"])


@asynccontextmanager
async def lifespan(api: FastAPI):
    engine = create_async_engine(Settings().journal_url.get_secret_value())
    try:
        api.state.client = Client(app, "cloud", "shop", engine)
        yield
    finally:
        await engine.dispose()


api = FastAPI(lifespan=lifespan)


@api.post("/labels/{order_id}", status_code=202)
async def submit(order_id: str, request: Request):
    run = await request.app.state.client.start(
        pack, order_id, idempotency_key=f"pack-{order_id}"
    )
    return {"run_id": run.run_id, "status_url": f"/runs/{run.run_id}"}


@api.get("/runs/{run_id}")
async def status(run_id: UUID, request: Request):
    try:
        run = await request.app.state.client.get_run(str(run_id))
        return {"status": await run.status()}
    except NoResultFound as exc:
        raise HTTPException(404, "Unknown run") from exc
```

Задайте в `JOURNAL_URL` строку подключения клиента вида `postgresql+psycopg://` и запустите `python -m uvicorn label_api:api`. В `/docs` дважды отправьте `POST /labels/BOX-17`, сравните идентификаторы запусков и запрашивайте `status_url` до получения `SUCCEEDED`. Пример рассчитан на одного доверенного арендатора. Перед выдачей данных клиенту проверьте его личность и право доступа к запуску.
