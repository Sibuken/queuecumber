# Воркеры в Kubernetes

Создайте отдельный Job на каждую сборку. Job может завершиться после того, как воркер закончит работу. Старая группа останется доступной до передачи нагрузки. HTTP API запускайте отдельно.

## 1. Подготовьте пространство имён

Скопируйте [шаблон Job](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/kubernetes/worker.yaml) в `worker.yaml`. Подготовьте отдельное пространство имён, доступный узлам образ и Job мигратора с командой `["queuecumber","db","migrate"]`. Передайте мигратору отдельный Secret с прямым подключением владельца, то же приложение и ту же сборку, что у воркера. Выберите нужное пространство имён в kubectl. В `migrator-db` поместите `QUEUECUMBER_LISTEN_DSN` владельца. Сохраните манифест в `migrate.yaml` и подставьте свой образ в оба Job. Используйте отдельное имя Job мигратора для каждой сборки.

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

Проверьте код завершения и [назначьте рабочие права](production.md).

Создайте `worker-db` с `QUEUECUMBER_DSN` и `QUEUECUMBER_LISTEN_DSN` для рабочей роли. Замените в шаблоне образ, сборку и путь импорта. Для урока про этикетки задайте следующие поля контейнера воркера. Подставьте имя опубликованного вами образа.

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

## 2. Проверьте запуск

Сохраните проверки и настройки безопасности из шаблона. Задайте запросы и лимиты CPU и памяти в соответствии с [размерами пулов](scaling.md). Укажите одинаковое количество реплик в `parallelism` и `completions`. Команды рассчитаны на Job с именем `worker-a`. Сначала выберите нужное пространство имён в kubectl.

```bash
kubectl apply -f worker.yaml
kubectl get pods -l job-name=worker-a
kubectl wait --for=condition=Ready pod -l job-name=worker-a --timeout=150s
kubectl logs job/worker-a
```

Используйте `/startupz` для прогрева, `/livez` для проверки работы супервизора, `/readyz` для готовности. Отдельно проверьте [активную сборку](../guides/deploy.md). Для обновления создайте второй Job с другим именем. После прогрева активируйте сборку, дождитесь `DRAINED` у всех старых сессий и `Complete` у прежнего Job. Только затем удаляйте его. Учтите [время остановки](shutdown.md).

## 3. Запуск по требованию через KEDA

Для [ScaledJob и TriggerAuthentication](https://github.com/Sibuken/queuecumber/blob/master/examples/deployment/kubernetes/demand.yaml) установите KEDA и создайте Secret `watcher-db` с `WATCH_DSN` наблюдателя. Согласуйте приложение, образ, очередь и сборку в воркере и запросе проверки нагрузки. Шаблон проверяет очередь по умолчанию и ограничивает ScaledJob одной репликой.

До удаления постоянной реплики проверьте готовность триггера и доступность внешней метрики. В тестовой очереди отправьте запрос без работающих воркеров. Убедитесь, что появляется Job и запрос выполняется. Завершайте работающие Job через drain. По нулевой метрике спроса нельзя определить, закончилась ли текущая activity.
