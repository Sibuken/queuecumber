# Run workers on Kubernetes

Use one Job per build. A Job can finish after the worker drains. This lets you keep the old group intact until it has handed over execution. Use a separate workload for the HTTP API.

## 1. Prepare the namespace

Start with [the worker Job](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/kubernetes/worker.yaml). Copy it to `worker.yaml`. Use an isolated namespace, a registry image available to the nodes and a dedicated migration Job with command `["queuecumber","db","migrate"]`. Give the migration Job its own Secret with a direct owner connection and the same app and build as the worker. Select the target namespace in kubectl. Put the owner's `QUEUECUMBER_LISTEN_DSN` in `migrator-db`, save the manifest below as `migrate.yaml` and substitute your image in both Jobs. Use a distinct migration Job name per release.

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: migrate-labels}
spec:
  backoffLimit: 1
  template:
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      containers:
        - name: migrate
          image: queuecumber:labels
          command: ["queuecumber", "db", "migrate"]
          envFrom:
            - secretRef: {name: migrator-db}
          env:
            - {name: QUEUECUMBER_APP, value: "examples.labels:app"}
            - {name: QUEUECUMBER_BUILD, value: "001"}
```

```bash
kubectl apply -f migrate.yaml
kubectl wait --for=condition=Complete job/migrate-labels --timeout=150s
kubectl logs job/migrate-labels
```

Check the exit status and [apply worker grants](production.md).

Create `worker-db` with `QUEUECUMBER_DSN` and `QUEUECUMBER_LISTEN_DSN` for the runtime login. Replace the template image, build and import target. For the label tutorial set the following fields in the worker container. Replace the example image with the one you published.

```yaml
image: queuecumber:labels
envFrom:
  - secretRef: {name: worker-db}
env:
  - {name: QUEUECUMBER_APP, value: "examples.labels:app"}
  - {name: QUEUECUMBER_BUILD, value: "001"}
  - {name: QUEUECUMBER_HTTP, value: "0.0.0.0:8080"}
  - {name: QUEUECUMBER_POOLS, value: '{"workflow":1,"async_io":2}'}
```

## 2. Verify startup

Keep the template's probes and security context. Set CPU and memory requests and limits based on [pool sizes](scaling.md). Set `parallelism` and `completions` to the same replica count. Keep the Job name `worker-a` for these commands. Select the intended namespace in kubectl first.

```bash
kubectl apply -f worker.yaml
kubectl get pods -l job-name=worker-a
kubectl wait --for=condition=Ready pod -l job-name=worker-a --timeout=150s
kubectl logs job/worker-a
```

Use `/startupz` for initial warmup, `/livez` for supervisor progress and `/readyz` for readiness. Check the [active build](../guides/deploy.md) separately. For an update, create a second Job with its own name. Activate it when ready, then wait for `DRAINED` on every old session and `Complete` on the old Job before removal. Preserve the [shutdown budget](shutdown.md).

## 3. Wake a worker with KEDA

The [ScaledJob and TriggerAuthentication](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/kubernetes/demand.yaml) require KEDA and a `watcher-db` Secret containing `WATCH_DSN` for the observer. Match the app, image, queue and build in the worker and demand query. The template checks the default queue and caps the ScaledJob at one replica.

Verify trigger readiness and the external metric before removing warm capacity. On a test queue, enqueue a request with no worker running and verify that a Job appears and completes the request. Drain running Jobs explicitly. A zero metric alone cannot tell you whether an activity is still executing.
