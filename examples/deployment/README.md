# Deploy a Queuecumber worker

Use these templates with an existing PostgreSQL journal. For a first run with a disposable database, follow the [label tutorial](../../docs/site/en/tutorial/first-workflow.md).

| Goal | Files | Guide |
| --- | --- | --- |
| Run a worker on a Docker host | [Compose service](compose/compose.yaml) | [Build, migrate and start two replicas](../../docs/site/en/deployment/compose.md) |
| Keep a worker running on Kubernetes | [Worker Job](kubernetes/worker.yaml) | [Set up the namespace and check readiness](../../docs/site/en/deployment/kubernetes.md) |
| Start Kubernetes workers on demand | [KEDA ScaledJob and TriggerAuthentication](kubernetes/demand.yaml) | [Check demand and hand over a build](../../docs/site/en/deployment/kubernetes.md) |

Use the same application, image and build for migrations and workers. A fresh journal starts with build `001`. The Kubernetes templates use the release lab's build `a`. Set the worker build and the KEDA query to match your active deployment. Provide separate credentials for migration, execution and observation. See the [production checklist](../../docs/site/en/deployment/production.md).

## Optional Compose observer

A running worker can start its own executors. If you want to stop the last container, keep an observer on the Docker host. It checks PostgreSQL for due work and starts only the `worker` service. Keep the Docker socket off the worker.

Install `queuecumber[postgres]` on the host. Supply the Compose environment, `QC_BUILD` and the observer's `WATCH_DSN`. Use a trusted Compose file for your own project. For example, from the repository root, run the observer under supervision.

```sh
python -m queuecumber.watcher labels-a --file examples/deployment/compose/compose.yaml
```

You can also set `COMPOSE_FILE` to a single absolute path. Before draining the last worker, check the observer from a second shell using the same project and build.

```sh
python -m queuecumber.watcher labels-a --check-minimum 0
```

Keep a worker running if the check fails. The observer never stops a service.
