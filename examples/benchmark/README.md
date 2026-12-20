# Compare three FastAPI request paths

[Examples](../README.md) · [Примеры](../README.ru.md) · [Результаты и сравнение четырёх систем](comparison.ru.md)

```sh
make bench-examples
make bench-examples BENCH_ARGS="--count 200 --concurrency 4 --delay-ms 100"
```

Run on an idle host. Defaults are 30 measured requests per route, concurrency 1 and 10 ms of simulated I/O. [One Uvicorn process](api.py) receives every request. Each path waits for the [same carrier quote](../from_prefect/job.py). The client verifies the returned label against a unique order ID.

| POST route | Execution |
| --- | --- |
| /run/direct | Inline coroutine with no durable state |
| /run/prefect | Deployment on a separate [Process worker](https://docs.prefect.io/v3/concepts/workers), local Prefect server with PostgreSQL |
| /run/queuecumber | PostgreSQL journal, separate Docker worker with one workflow and two async slots, client polling every 50 ms |

This compares end-to-end integrations. Prefect uses a process pool named quotes. Its worker polls every 100 ms and runs up to two flows at once. Each flow runs in a new subprocess with an uncached task. The API reads the persisted result from shared local storage and checks the task PID against its own PID and the worker PID. Both clients poll for completion every 50 ms. Measurements include scheduling, process startup and result retrieval. The direct path provides a baseline. No route returns early with 202.

[The driver](run.py) skips two warmups per route, rotates the route order after each round and sends batches with up to the configured concurrency. Throughput divides completions by active batch seconds per route. A failed request stops the run and leaves the status incomplete. Look in the printed directory for these files.

- `samples.jsonl` with individual measurements in milliseconds.
- `benchmark.json` with versions, configuration and nearest-rank p50, p95 and p99. For fewer than 100 requests p99 is the maximum.
- `comparison.md` with the table. Start and finish are relative to request dispatch. Work is the time inside the carrier function. HTTP uses the client's monotonic clock through response receipt.

Start and finish assume a local Docker host. Ten PostgreSQL probes estimate its clock offset using the shortest round trip. Half that round trip estimates uncertainty at calibration. Clock drift can affect these two metrics. Compare HTTP first and repeat the run before interpreting small differences.

## Как читать результаты

По умолчанию для каждого маршрута выполняются 30 запросов по одному, с имитацией ввода-вывода длительностью 10 мс. Вторая команда выше увеличивает нагрузку. Используйте свободную машину. Все запросы приходят в один FastAPI и ждут результата одной функции. Каждый заказ получает уникальный ID. Проверяется совпадение метки с ID.

Прямой вызов выполняется без журнала. FastAPI отправляет запрос в deployment на отдельном сервере Prefect с PostgreSQL. [Process worker](https://docs.prefect.io/v3/concepts/workers) опрашивает пул quotes каждые 100 мс, одновременно выполняет до двух flow и запускает каждый в отдельном процессе. Кэш task отключён. Результат сохраняется на общем локальном диске. FastAPI проверяет, что PID задачи отличается от PID API и воркера. Замер включает ожидание выдачи, запуск процесса и получение результата. Queuecumber сохраняет запуск в PostgreSQL, использует отдельный воркер с одним слотом workflow и двумя async-слотами. Оба клиента проверяют готовность результата каждые 50 мс.

Два прогревочных запроса каждого типа исключены. Маршруты меняются местами после каждого круга. Пропускная способность учитывает только время обработки партий данного маршрута. При ошибке проверка останавливается с отметкой incomplete.

В указанном каталоге появятся сырые замеры `samples.jsonl`, настройки и квантили `benchmark.json`, таблица `comparison.md`. Start и Finish отсчитываются от отправки запроса до начала и конца расчёта. Work показывает длительность самого расчёта. Для поправки часов Docker берётся самый быстрый из десяти запросов PostgreSQL. Половина его длительности даёт оценку погрешности в момент калибровки. При дрейфе часов ориентируйтесь на HTTP, измеренный монотонными часами клиента. Для выборки меньше 100 значение p99 совпадает с максимумом. Повторите замеры перед выводами о небольших различиях.
