# Подключение клиента к PostgreSQL

Бэкенд — часть Python-клиента, которая отправляет команды и читает состояние запусков. Воркер хранит журнал, таймеры и аренды в PostgreSQL. Это поддерживаемая СУБД для выполнения с сохранением состояния. [Redis](../integrations/redis.md) можно использовать как источник данных внутри activity.

## С чего начать

| Задача | Что настроить |
| --- | --- |
| Запустить локальное вычисление без БД | [Базовый SDK и `activate`](../tutorial/quickstart.md) |
| Попробовать воркер с временной PostgreSQL | [Урок про этикетки](../tutorial/first-workflow.md) |
| Подключить существующее приложение | Выберите [структуру БД](../guides/databases.md) и [примените миграции журнала](migrations.md) |
| Записать заказ и запуск одной транзакцией | [Общая сессия SQLAlchemy](../integrations/sqlalchemy.md) |
| Хранить журнал в другой базе | [Транзакционный outbox](outbox.md) |

В каждом Python-окружении, которое работает с базой, установите зависимости PostgreSQL. В них входят psycopg и SQLAlchemy. Поддерживаются ветки SQLAlchemy 2.0 начиная с 2.0.44 и 2.1. Для установки пакета используйте первую команду, для разработки из корня репозитория с установленным Rust — вторую.

```bash
uv pip install --only-binary=:all: 'queuecumber[postgres]>=0.6.1'
uv sync --locked --extra postgres
```

## Отправьте заказ из Python

Подготовьте журнал с миграциями и воркер с `examples.labels:app`. Сохраните скрипт в корне репозитория. В окружении клиента укажите `JOURNAL_URL` с адресом SQLAlchemy, например `postgresql+psycopg://shop@127.0.0.1/qc`. Учётной записи клиента нужен доступ к журналу. Данные мигратора храните отдельно.

```python
import asyncio
import os
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import create_async_engine

from examples.labels import app, pack
from queuecumber import Client
from queuecumber.postgres import Postgres
from queuecumber.settings import SecretStr


@dataclass(frozen=True)
class Settings:
    journal_url: SecretStr = SecretStr(os.environ["JOURNAL_URL"])


async def main() -> None:
    engine = create_async_engine(Settings().journal_url.get_secret_value())
    try:
        backend = Postgres(engine)
        client = Client(app, "cloud", "shop", backend=backend)
        try:
            run = await client.start(pack, "box-17", idempotency_key="pack-box-17")
            print(run.run_id)
            print(await run.result(timeout=30))
        finally:
            await client.aclose()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
```

Вы получите идентификатор запуска и `READY / BOX-17`. Повторный вызов с теми же данными и ключом вернёт исходный запуск в течение срока хранения ключа. В сервисе создайте движок при старте и закройте его при остановке, как в [примере FastAPI](../integrations/fastapi.md).

## Используйте существующий движок

Вызов `Client(app, "cloud", "shop", engine)` создаёт тот же `Postgres` внутри клиента. Передайте ровно один параметр, `engine` или `backend=`. Если передать оба или пропустить оба, возникнет `TypeError`. Приложение управляет движком и его пулом соединений.

| Подключение | Формат | Кто использует |
| --- | --- | --- |
| `AsyncEngine` SQLAlchemy | `postgresql+psycopg://…` | Код приложения, включая `JOURNAL_URL` в этом примере |
| `QUEUECUMBER_DSN` | `postgresql://…` | Воркер для запросов и relay для доставки в журнал |
| `QUEUECUMBER_LISTEN_DSN` | `postgresql://…` | Мигратор или воркер для прямого подключения к журналу и подписки на уведомления |
| `QUEUECUMBER_OUTBOX_DSN` | `postgresql://…` | Команды outbox в базе приложения |

`JOURNAL_URL` используется в примере. При создании клиента нужен движок или бэкенд, даже если переменные окружения воркера уже заданы.

## За что отвечает бэкенд

Клиент проверяет входные данные и регистрацию обработчика, а также вызывает переданную функцию авторизации. Бэкенд применяет команды и читает результаты в пределах пространства имён и арендатора. Для проверки вызовов без PostgreSQL можно подключить [тестовый бэкенд](contract.md). Эта настройка действует только на Python-клиент. Воркер на Rust продолжает подключаться к указанному для него журналу.
