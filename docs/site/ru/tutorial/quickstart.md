# Попробуйте Python SDK

Для локального вычисления достаточно Python 3.14 и пакета Queuecumber. Создайте пустой каталог, перейдите в него и установите SDK с помощью uv.

```bash
uv venv --python 3.14
uv pip install --only-binary=:all: 'queuecumber>=0.4.1'
.venv/bin/queuecumber --version
```

Сохраните код в `label.py`.

```python
import asyncio

from queuecumber import App, WorkflowContext, activate

app = App("cloud")


@app.workflow(name="demo.label.v1")
async def label(ctx: WorkflowContext, order: str) -> str:
    return f"READY / {order}"


async def main() -> None:
    result = await activate(label, "BOX-17", [], "local")
    print(result["success"])


if __name__ == "__main__":
    asyncio.run(main())
```

Выполните `.venv/bin/python label.py`. Вы увидите `READY / BOX-17`. Измените номер заказа и повторите запуск.

## Что произошло

`App` регистрирует типизированный обработчик. `activate` вызывает его один раз с пустой историей. Результат остаётся в памяти процесса. Если workflow ждёт или вызывает activity, он может вернуть команду для воркера. Сам по себе локальный вызов не выполнит эту команду и не восстановит работу после сбоя.

## Сохраните прогресс в PostgreSQL

В [первом уроке с сохранением состояния](first-workflow.md) вы запустите PostgreSQL и воркер через Docker Compose из репозитория. Образ содержит исполняемый файл на Rust и Python SDK. Для установки на хосте откройте [руководство по Linux и systemd](../deployment/host.md).

Для подключения из своего Python-окружения сначала [установите зависимости PostgreSQL](../backend/client.md).
