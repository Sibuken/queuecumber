# Перенос запроса к перевозчику с Prefect

```bash
uv run --project examples --locked python -m examples.stack migrate
```

Вы должны получить `GROUND / BOX-17` дважды. Сравните flow Prefect в `before.py` с workflow Queuecumber в `after.py`. Оба вызывают один и тот же имитатор сервиса перевозчика из `job.py`. Найдите место, где клиент передаёт ключ запроса и ждёт результат.

{% list tabs %}

- before.py

  {% code "/examples/from_prefect/before.py" lang="python" %}

- after.py

  {% code "/examples/from_prefect/after.py" lang="python" %}

- job.py

  {% code "/examples/from_prefect/job.py" lang="python" %}

{% endlist %}

Здесь сравниваются полученные этикетки. Чтобы измерить задержку с отдельным воркером Prefect в режиме Process, запустите [тест HTTP-запросов](benchmark.md).

[План перехода](../integrations/prefect.md) · [Исходники на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/from_prefect)
