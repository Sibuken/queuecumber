# Как совместить I/O и вычисления

Два склада заказали отрезки стали длиной 8100, 7200 и 4800 мм. В наличии пруток длиной 12 000 мм. Если сначала выполнить самую длинную заявку, останется 3900 мм.

```bash
uv run --project examples --locked python -m examples.stack mixed
```

Ожидаемый результат — `[7200, 4800]` без остатка. Проверьте, какие пулы записаны для шагов `s1` и `s2`. Чтобы выполнить только один шаг, замените `mixed` на `io` или `cpu`.

| Файл | На что обратить внимание |
| --- | --- |
| `mixed.py` | Workflow передаёт записанный результат чтения в расчёт раскроя. |
| `io_bound.py` | В пуле `async_io` два запроса к PostgreSQL выполняются параллельно через отдельные соединения. |
| `cpu_bound.py` | Синхронный обработчик в пуле `isolated` учитывает каждую заявку не более одного раза. |
| `demo.py` | Исходные данные и проверки для трёх режимов. |

{% list tabs %}

- mixed.py

  {% code "/examples/workloads/mixed.py" lang="python" %}

- io_bound.py

  {% code "/examples/workloads/io_bound.py" lang="python" %}

- cpu_bound.py

  {% code "/examples/workloads/cpu_bound.py" lang="python" %}

- demo.py

  {% code "/examples/workloads/demo.py" lang="python" %}

{% endlist %}

Расчёт плана не резервирует металл. Перед резервированием повторно проверьте наличие.

[Выбор пулов выполнения](../guides/pools.md) · [Исходники на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/workloads)
