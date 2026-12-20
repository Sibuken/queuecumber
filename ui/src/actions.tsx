import { useEffect, useRef, useState } from "react";
import {
  Paging,
  ApiError,
  request,
  segment,
  url,
  useNav,
  useRead,
  type Run,
  type Reply,
  type Intent,
} from "./client";
import { date } from "./time";
import s from "./style.module.css";

export function Confirm({
  intent,
  csrf,
  close,
}: {
  intent: Intent;
  csrf: string;
  close: (msg: string) => void;
}) {
  const { scope, stale } = useNav();
  const ref = useRef<HTMLDialogElement>(null);
  const [waiting, set] = useState(false),
    [uncertain, retry] = useState(false),
    [error, fail] = useState("");
  const pending = useRef<{ key: string; body: string } | null>(null);
  const running = useRef(false);
  const abort = useRef(new AbortController());
  useEffect(() => {
    const dialog = ref.current!;
    dialog.showModal();
    return () => {
      abort.current.abort();
      dialog.close();
    };
  }, []);
  async function send(form: HTMLFormElement) {
    if (stale || running.current) return;
    if (!pending.current) {
      const reason = String(new FormData(form).get("reason")).trim();
      if (!reason) {
        fail("Укажите причину");
        return;
      }
      pending.current = {
        key: crypto.randomUUID(),
        body: JSON.stringify({ ...intent.body, reason }),
      };
    }
    running.current = true;
    set(true);
    fail("");
    const { key, body } = pending.current;
    try {
      const result = await request<{
        run_id?: string;
        receipt_id?: string;
        outcome?: string;
      }>(url(scope, intent.path, intent.infra), {
        method: "POST",
        headers: {
          "X-CSRF-Token": csrf,
          "Idempotency-Key": key,
          "Content-Type": "application/json",
        },
        body,
        signal: abort.current.signal,
      });
      close(
        (result.outcome === "created"
          ? "Создан запуск"
          : result.outcome
            ? "Найден запуск"
            : "Принято") +
          " · " +
          (result.run_id || result.receipt_id || intent.target),
      );
    } catch (e) {
      if (abort.current.signal.aborted) return;
      if (e instanceof ApiError && e.status < 500) {
        if (e.status === 409) {
          close(e.message + " · " + e.code + ". Подтвердите заново.");
          return;
        }
        pending.current = null;
        retry(false);
        fail(e.message + " · " + e.code);
      } else {
        retry(true);
        fail("Исход неизвестен. Сохранён ключ " + key);
      }
    } finally {
      running.current = false;
      set(false);
    }
  }
  return (
    <dialog
      ref={ref}
      onCancel={(e) => {
        e.preventDefault();
        if (!waiting) close("");
      }}
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void send(e.currentTarget);
        }}
      >
        <h2>{intent.title}</h2>
        <code>{intent.target}</code>
        <p>{intent.effect}</p>
        <label>
          Причина
          <input name="reason" maxLength={1024} required readOnly={uncertain} />
        </label>
        {error && <p role="alert">{error}</p>}
        <footer>
          <button type="button" disabled={waiting} onClick={() => close("")}>
            Закрыть
          </button>
          <button className={s.primary} disabled={waiting || stale}>
            {uncertain ? "Повторить запрос" : "Подтвердить"}
          </button>
        </footer>
      </form>
    </dialog>
  );
}

type Shape = {
  type?: string;
  properties?: Record<string, Shape>;
  required?: string[];
};
function Fields({
  shape,
  value,
  submit,
  button,
  disabled,
}: {
  shape: Shape;
  value?: unknown;
  submit: (v: unknown) => void;
  button: string;
  disabled: boolean;
}) {
  const [error, set] = useState("");
  const fields = shape.properties || { value: shape };
  return (
    <form
      onSubmit={(e) => {
        e.preventDefault();
        try {
          const form = new FormData(e.currentTarget);
          const data: Record<string, unknown> = {};
          for (const [key, f] of Object.entries(fields)) {
            const v = String(form.get(key));
            if (!v && shape.properties && !shape.required?.includes(key))
              continue;
            data[key] = f.type === "string" ? v : JSON.parse(v);
          }
          submit(shape.properties ? data : data.value);
          set("");
        } catch {
          set("Проверьте JSON и типы полей");
        }
      }}
    >
      {Object.entries(fields).map(([k, f]) => (
        <label key={k}>
          {k}
          <input
            name={k}
            required={!shape.properties || shape.required?.includes(k)}
            type={
              ["number", "integer"].includes(f.type || "") ? "number" : "text"
            }
            step={f.type === "number" ? "any" : undefined}
            placeholder={f.type === "string" ? "Строка" : f.type + " · JSON"}
            defaultValue={String(value ?? "")}
          />
        </label>
      ))}
      {error && <p role="alert">{error}</p>}
      <button disabled={disabled} className={s.primary}>
        {button}
      </button>
    </form>
  );
}
type Workflow = Reply<"listWorkflows">["items"][number];
export function Catalog() {
  const nav = useNav(),
    [stack, set] = useState<string[]>([]);
  const { data, error } = useRead<Reply<"listWorkflows">>(
    "workflows" + (stack.length ? "?cursor=" + stack.at(-1) : ""),
  );
  return (
    <>
      {!data ? (
        <p role={error ? "alert" : undefined}>{error || "Загрузка…"}</p>
      ) : !data.items.length ? (
        "Каталог пуст"
      ) : (
        data.items.map((w) => (
          <section key={w.workflow}>
            <small>WORKFLOW · V{w.version}</small>
            <h2>{w.workflow}</h2>
            <Fields
              shape={w.input_schema}
              button="Запустить"
              disabled={!w.manual_start || nav.stale}
              submit={(input) =>
                nav.ask({
                  title: "Запустить workflow",
                  path: "runs",
                  target: w.workflow,
                  effect: "Новая заявка в проекте " + nav.scope.tenant,
                  body: { workflow: w.workflow, version: w.version, input },
                })
              }
            />
          </section>
        ))
      )}
      <Paging
        next={data?.next_cursor}
        go={(c) => set([...stack, c])}
        back={stack.length ? () => set(stack.slice(0, -1)) : undefined}
      />
    </>
  );
}
export function RunControls({ run: r }: { run: Run }) {
  const nav = useNav(),
    root = "runs/" + r.run_id + "/";
  const may = (p: string) => nav.rights.includes("runs." + p);
  const catalog = useRead<Reply<"listWorkflows">>(
    may("signal") && !r.closed_at ? "workflows?limit=200" : "",
  );
  const w = catalog.data?.items.find((w) => w.workflow === r.workflow);
  const group = !!(r.summary.failed || r.summary.timed_out);
  return (
    <div className={s.row}>
      {!r.closed_at && may("cancel") && (
        <button
          disabled={nav.stale}
          onClick={() =>
            nav.ask({
              title: "Отменить запуск",
              target: r.run_id,
              path: root + "cancel",
              effect: "Новые дети не стартуют. Начатые смогут завершиться.",
              body: {},
            })
          }
        >
          Отменить
        </button>
      )}
      {r.closed_at &&
        may("rerun") &&
        (group || ["FAILED", "TIMED_OUT"].includes(r.state)) && (
          <button
            className={s.primary}
            disabled={nav.stale}
            onClick={() =>
              nav.ask({
                title: "Повторить ошибки",
                target: r.run_id,
                path: root + "reruns",
                effect: group
                  ? "Новая заявка только для неудачных позиций · " +
                    ((r.summary.failed || 0) + (r.summary.timed_out || 0))
                  : "Будет создан новый связанный запуск.",
                body: { failed_only: group },
              })
            }
          >
            Повторить ошибки
          </button>
        )}
      {Object.entries(w?.signals || {}).map(([key, shape]) => (
        <details key={key}>
          <summary>Сигнал · {key}</summary>
          <Fields
            shape={shape as Shape}
            disabled={nav.stale}
            button="Отправить"
            submit={(payload) =>
              nav.ask({
                title: "Отправить сигнал",
                target: r.run_id,
                path: root + "signals",
                body: {
                  signal_type: key,
                  signal_id: crypto.randomUUID(),
                  payload,
                },
                effect: "Сигнал сохранится до ожидания.",
              })
            }
          />
        </details>
      ))}
    </div>
  );
}
type Item = Record<string, unknown>;
function pretty(v: unknown) {
  return typeof v === "object" ? JSON.stringify(v) : String(v ?? "—");
}
function Schedule({ item, workflows }: { item?: Item; workflows: Workflow[] }) {
  const nav = useNav(),
    [error, set] = useState("");
  return (
    <details>
      <summary>{item ? "Редактировать" : "Новое определение"}</summary>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          try {
            const form = Object.fromEntries(new FormData(e.currentTarget));
            const workflow = workflows.find(
              (w) => w.workflow === form.workflow,
            )!;
            const period = String(form.period);
            const when =
              form.mode === "cron"
                ? { cron: period }
                : form.mode === "at"
                  ? { at: new Date(period).toISOString() }
                  : { interval_ms: Number(period) };
            nav.ask({
              title: "Применить расписание",
              target: String(form.id),
              effect: "Следующие запуски будут созданы по новому определению.",
              path: "schedules",
              body: {
                expected_version: item?.version || 0,
                workflow: workflow.workflow,
                version: workflow.version,
                id: form.id,
                input: JSON.parse(String(form.input)),
                zone: form.zone,
                misfire: form.misfire,
                overlap: form.overlap,
                catch_up: Number(form.catch_up),
                ...when,
              },
            });
            set("");
          } catch {
            set("Проверьте JSON, workflow и период");
          }
        }}
      >
        <label>
          ID
          <input
            name="id"
            required
            readOnly={!!item}
            defaultValue={String(item?.id || "")}
          />
        </label>
        <label>
          Workflow
          <select name="workflow" defaultValue={String(item?.workflow || "")}>
            {workflows.map((w) => (
              <option key={w.workflow}>{w.workflow}</option>
            ))}
          </select>
        </label>
        <label>
          Вход JSON
          <input required name="input" />
        </label>
        <label>
          Часовой пояс
          <input
            required
            name="zone"
            defaultValue={String(item?.zone || "UTC")}
          />
        </label>
        <label>
          Тип
          <select name="mode" defaultValue={item?.cron ? "cron" : "interval"}>
            <option value="interval">Интервал, мс</option>
            <option>cron</option>
            <option value="at">Момент ISO</option>
          </select>
        </label>
        <label>
          Период
          <input
            required
            name="period"
            defaultValue={String(item?.cron || item?.interval_ms || "")}
          />
        </label>
        <label>
          Пропуски
          <select name="misfire">
            <option>SKIP</option>
            <option>COALESCE</option>
            <option>CATCH_UP</option>
          </select>
        </label>
        <label>
          Лимит
          <input
            name="catch_up"
            type="number"
            min={1}
            max={100}
            defaultValue={1}
          />
        </label>
        <label>
          Перекрытие
          <select name="overlap">
            <option>LATEST</option>
            <option>SKIP</option>
            <option>PARALLEL</option>
          </select>
        </label>
        {error}
        <button disabled={nav.stale}>Применить</button>
      </form>
    </details>
  );
}
function Review({ item }: { item: Item }) {
  const nav = useNav(),
    [decision, change] = useState("confirm_success"),
    [error, fail] = useState("");
  return (
    <form
      onSubmit={(e) => {
        e.preventDefault();
        const v = String(new FormData(e.currentTarget).get("evidence"));
        try {
          nav.ask({
            title: "Подтвердить сверку",
            effect:
              "Записать исход без повторного вызова. Ревизия " + item.revision,
            target: String(item.effect_id),
            path: "runs/" + item.run_id + "/review",
            body: {
              attempt_id: item.attempt_id,
              step_id: item.step_id,
              effect_id: item.effect_id,
              expected_revision: item.revision,
              decision,
              ...(decision === "confirm_success"
                ? { result: JSON.parse(v) }
                : { error_code: v }),
            },
          });
        } catch {
          fail("Ожидается результат JSON");
        }
      }}
    >
      <select
        aria-label="Решение"
        value={decision}
        onChange={(e) => change(e.target.value)}
      >
        <option value="confirm_success">Успех</option>
        <option value="confirm_failure">Ошибка</option>
      </select>
      <label>
        {decision === "confirm_success"
          ? "Проверенный результат JSON"
          : "Код ошибки"}
        <input required name="evidence" />
      </label>
      {error}
      <button disabled={nav.stale}>Сверить</button>
    </form>
  );
}
const queueReasons: Record<string, [string, string]> = {
  LOCK: [
    "Блокировка ресурса",
    "Проверьте более ранние запуски с тем же ресурсом и открытые сверки.",
  ],
  QUOTA: ["Достигнут лимит", "Сравните занятые места с лимитом параллелизма."],
  DELAY: ["Отложенная команда", "Дождитесь срока выдачи команды."],
  RATE: [
    "Ограничение частоты",
    "Проверьте срок следующего допуска и политику частоты.",
  ],
  WINDOW: ["Ожидание окна", "Проверьте доступность окна выполнения."],
  UNKNOWN_ROUTE: [
    "Неизвестный маршрут",
    "Проверьте регистрацию обработчика, версию и очередь.",
  ],
  SLEEPING_POOL: [
    "Пул не запущен",
    "Проверьте число исполнителей и механизм пробуждения.",
  ],
  UNAVAILABLE_BUILD: [
    "Нет подходящей сборки",
    "Сверьте активную сборку с каталогом воркеров.",
  ],
  WAITING_SLOT: [
    "Ожидание выдачи",
    "Проверьте свободные слоты и скорость разбора очереди.",
  ],
};

function QueueRows({ rows }: { rows: Item[] }) {
  return (
    <div className={s.queues}>
      <p>
        Возраст считается с разрешённого срока выдачи. Блокировки ресурса
        относятся к запускам Queuecumber.
      </p>
      <div
        className={s.scroll}
        tabIndex={0}
        role="region"
        aria-label="Очереди по пулам"
      >
        <table aria-label="Диагностика очередей">
          <thead>
            <tr>
              <th>Очередь и пул</th>
              <th>Команд</th>
              <th>Возраст</th>
              <th>Ближайший срок</th>
              <th>Причина и проверка</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((item) => {
              const reason = String(item.reason);
              const [name, hint] = queueReasons[reason] ?? [reason, ""];
              return (
                <tr key={JSON.stringify([item.queue, item.pool, reason])}>
                  <td>
                    <strong>{String(item.queue)}</strong>
                    <small>{String(item.pool)}</small>
                  </td>
                  <td>{String(item.depth)}</td>
                  <td>
                    {typeof item.age_seconds === "number"
                      ? item.age_seconds + " с"
                      : "—"}
                  </td>
                  <td>
                    {typeof item.next_due_at === "string"
                      ? date(item.next_due_at)
                      : "—"}
                  </td>
                  <td>
                    <strong>{name}</strong> <code>{reason}</code>
                    <small>{hint}</small>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function List({
  path,
  title,
  infra = false,
  attention = false,
  workflows = [],
}: {
  path: string;
  title: string;
  infra?: boolean;
  attention?: boolean;
  workflows?: Workflow[];
}) {
  const nav = useNav();
  const { data, error } = useRead<{ items?: Item[] } & Item>(path, infra);
  const deployment = useRead<{ generation: number }>(
    path === "workers" && nav.infra.includes("deployments.read")
      ? "deployments/cloud"
      : "",
    true,
  ).data;
  const rows = data
    ? (data.items || [data]).filter(
        (i) =>
          !attention ||
          (path === "workers"
            ? i.overdue
            : path === "queues"
              ? [
                  "UNAVAILABLE_BUILD",
                  "SLEEPING_POOL",
                  "UNKNOWN_ROUTE",
                ].includes(String(i.reason))
              : path === "notifications"
                ? i.state === "exhausted"
                : true),
      )
    : [];
  return (
    <section>
      <h2>{title}</h2>
      {!data ? (
        <p role={error ? "alert" : undefined}>{error || "Загрузка…"}</p>
      ) : !rows.length ? (
        "Нет записей"
      ) : path === "queues" ? (
        <QueueRows rows={rows} />
      ) : (
        rows.map((item, i) => (
          <div
            className={s.entry}
            key={String(item.run_id || item.id || item.worker_session_id || i)}
          >
            <dl>
              {Object.entries(item).map(([k, v]) => (
                <div key={k}>
                  <dt>
                    {k === "generation" ? "Поколение" : k.replaceAll("_", " ")}
                  </dt>
                  <dd>{k.endsWith("_at") ? date(String(v)) : pretty(v)}</dd>
                </div>
              ))}
            </dl>
            {typeof item.run_id === "string" && (
              <button onClick={() => nav.open(String(item.run_id))}>
                Открыть
              </button>
            )}
            {path === "reviews" && <Review item={item} />}
            {path === "schedules" && nav.rights.includes("schedules.write") && (
              <>
                <button
                  disabled={nav.stale}
                  onClick={() =>
                    nav.ask({
                      title: "Расписание",
                      target: String(item.id),
                      effect: item.paused
                        ? "Возобновить создание заявок"
                        : "Приостановить следующие старты",
                      path:
                        "schedules/" +
                        segment(String(item.id)) +
                        (item.paused ? "/resume" : "/pause"),
                      body: { expected_version: item.version },
                    })
                  }
                >
                  {item.paused ? "Возобновить" : "Пауза"}
                </button>
                {item.owner === "api" && (
                  <Schedule item={item} workflows={workflows} />
                )}
              </>
            )}
            {path === "workers" && deployment && (
              <>
                {nav.infra.includes("workers.drain") && (
                  <button
                    disabled={nav.stale || item.state !== "SERVING"}
                    onClick={() =>
                      nav.ask({
                        title: "Вывести реплику",
                        path: "workers/" + item.worker_session_id + "/drain",
                        infra: true,
                        target: String(item.worker_session_id),
                        effect:
                          "Новые попытки прекратятся. Поколение " +
                          deployment.generation,
                        body: {
                          expected_generation: deployment.generation,
                        },
                      })
                    }
                  >
                    Drain
                  </button>
                )}
                {nav.infra.includes("deployments.activate") && (
                  <button
                    disabled={nav.stale || !item.ready}
                    onClick={() =>
                      nav.ask({
                        title: "Сменить сборку",
                        target: String(item.build_id),
                        infra: true,
                        effect:
                          "Переключить группу cloud. Поколение " +
                          deployment.generation,
                        path: "deployments/cloud/activate",
                        body: {
                          build_id: item.build_id,
                          expected_generation: deployment.generation,
                        },
                      })
                    }
                  >
                    Активировать
                  </button>
                )}
              </>
            )}
          </div>
        ))
      )}
    </section>
  );
}
export function Operations({ page }: { page: number }) {
  const nav = useNav(),
    [create, set] = useState(false);
  const workflows =
    useRead<Reply<"listWorkflows">>(page === 3 ? "workflows?limit=200" : "")
      .data?.items || [];
  if (page === 5)
    return (
      <>
        {nav.rights.includes("audit.read") && (
          <List path="audit" title="Команды проекта" />
        )}
        {nav.infra.includes("audit.read") && (
          <List path="audit" infra title="Инфраструктура" />
        )}
      </>
    );
  if (page === 3)
    return (
      <>
        {nav.rights.includes("schedules.write") && (
          <button onClick={() => set(!create)}>Создать расписание</button>
        )}
        {create && (
          <section>
            <Schedule workflows={workflows} />
          </section>
        )}
        <List path="schedules" title="План запусков" workflows={workflows} />
      </>
    );
  return (
    <>
      {page === 2 ? (
        <>
          <List path="runs?has_errors=true" title="С ошибками" />
          <List
            path="runs?view=flat&state=NON_DETERMINISTIC"
            title="Расхождение истории"
          />
          <List
            path="runs?view=flat&state=NEEDS_REVIEW"
            title="Остановленные шаги и компенсации"
          />
          {nav.rights.includes("review.resolve") && (
            <List path="reviews" title="Сверки" />
          )}
          {nav.rights.includes("notifications.read") && (
            <List attention path="notifications" title="Сбои доставки" />
          )}
        </>
      ) : (
        <>
          <List infra path="deployments/cloud" title="Активная сборка" />
          <List infra path="limits" title="Лимиты" />
        </>
      )}
      <List
        infra
        attention={page === 2}
        path="queues"
        title={page === 2 ? "Нет исполнителя" : "Очереди"}
      />
      <List
        infra
        attention={page === 2}
        path="workers"
        title={page === 2 ? "Просроченный drain" : "Воркеры"}
      />
    </>
  );
}
