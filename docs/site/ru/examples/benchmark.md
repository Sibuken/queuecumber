# Сравнение задержек HTTP-запросов

Сколько времени клиент ждёт расчёта тарифа перевозчика? [Подготовьте окружение](index.md) и запустите тест на свободном хосте. Каждый маршрут FastAPI ждёт результат одного и того же [запроса к перевозчику](prefect.md).

```bash
make bench-examples
```

| Маршрут | Где выполняется запрос |
| --- | --- |
| `/run/prefect_warm` | Поток/задача Prefect в процессе API с подключением к серверу Prefect и PostgreSQL |
| `/run/prefect` | На отдельном воркере Prefect в режиме Process с подключением к серверу Prefect |
| `/run/queuecumber` | На воркере Queuecumber с подключением к PostgreSQL |
| `/run/temporal` | На воркере Temporal с подключением к серверу Temporal на PostgreSQL |

В `api.py` описаны маршруты, в `run.py` — порядок отправки запросов, в `stats.py` — расчёт перцентилей задержки.

{% list tabs %}

- api.py

  {% code "/examples/benchmark/api.py" lang="python" %}

- run.py

  {% code "/examples/benchmark/run.py" lang="python" %}

- stats.py

  {% code "/examples/benchmark/stats.py" lang="python" %}

{% endlist %}

Откройте `comparison.md` в каталоге отчёта, путь к которому выведет команда. Сравните `start_ms`, `work_ms` и `http_ms` в `samples.jsonl`. Они показывают время до начала работы, длительность вызова обработчика и полное время запроса.

[Код теста и результаты на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/benchmark) · [Сравнение возможностей](../concepts/comparison.md)
