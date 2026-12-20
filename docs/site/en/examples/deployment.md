# Worker manifests for Compose and Kubernetes

Use these templates with an existing PostgreSQL journal. For a disposable database, start with the [label example](hello.md).

| File | How to use it |
| --- | --- |
| `compose.yaml` | [Connect a worker](../deployment/compose.md) to an existing Docker network. |
| `worker.yaml` | Run a [Kubernetes Job](../deployment/kubernetes.md) with a worker. |
| `demand.yaml` | Start workers on demand with a KEDA ScaledJob. |

The Kubernetes templates refer to the sample application and build `a`. Set the image, application, credentials and build for your deployment. Check that the KEDA query selects the same build as the worker.

{% list tabs %}

- compose.yaml

  {% code "/examples/deployment/compose/compose.yaml" lang="yaml" %}

- worker.yaml

  {% code "/examples/deployment/kubernetes/worker.yaml" lang="yaml" %}

- demand.yaml

  {% code "/examples/deployment/kubernetes/demand.yaml" lang="yaml" %}

{% endlist %}

[Production checklist](../deployment/production.md) · [Source on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/deployment)
