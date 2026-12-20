# Манифесты воркеров для Compose и Kubernetes

Эти шаблоны рассчитаны на существующий журнал PostgreSQL. Для запуска с временной базой начните с [примера с этикеткой](hello.md).

| Файл | Как использовать |
| --- | --- |
| `compose.yaml` | [Подключите воркер](../deployment/compose.md) к существующей сети Docker. |
| `worker.yaml` | Запустите воркер через [Job в Kubernetes](../deployment/kubernetes.md). |
| `demand.yaml` | Запускайте воркеры по запросу через KEDA ScaledJob. |

В шаблонах Kubernetes указаны демонстрационное приложение и сборка `a`. Подставьте свои образ, приложение, реквизиты доступа и сборку. Проверьте, что запрос KEDA выбирает ту же сборку, что и воркер.

{% list tabs %}

- compose.yaml

  {% code "/examples/deployment/compose/compose.yaml" lang="yaml" %}

- worker.yaml

  {% code "/examples/deployment/kubernetes/worker.yaml" lang="yaml" %}

- demand.yaml

  {% code "/examples/deployment/kubernetes/demand.yaml" lang="yaml" %}

{% endlist %}

[Подготовка к эксплуатации](../deployment/production.md) · [Исходники на GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/deployment)
