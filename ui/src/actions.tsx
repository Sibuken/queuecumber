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
        fail("Enter a reason");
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
          ? "Run created"
          : result.outcome
            ? "Run found"
            : "Accepted") +
          " · " +
          (result.run_id || result.receipt_id || intent.target),
      );
    } catch (e) {
      if (abort.current.signal.aborted) return;
      if (e instanceof ApiError && e.status < 500) {
        if (e.status === 409) {
          close(e.message + " · " + e.code + ". Confirm again.");
          return;
        }
        pending.current = null;
        retry(false);
        fail(e.message + " · " + e.code);
      } else {
        retry(true);
        fail("Outcome unknown. Key saved " + key);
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
          Reason
          <input name="reason" maxLength={1024} required readOnly={uncertain} />
        </label>
        {error && <p role="alert">{error}</p>}
        <footer>
          <button type="button" disabled={waiting} onClick={() => close("")}>
            Close
          </button>
          <button className={s.primary} disabled={waiting || stale}>
            {uncertain ? "Retry request" : "Confirm"}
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
          set("Check JSON and field types");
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
            placeholder={f.type === "string" ? "Row" : f.type + " · JSON"}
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
        <p role={error ? "alert" : undefined}>{error || "Loading…"}</p>
      ) : !data.items.length ? (
        "Empty catalog"
      ) : (
        data.items.map((w) => (
          <section key={w.workflow}>
            <small>WORKFLOW · V{w.version}</small>
            <h2>{w.workflow}</h2>
            <Fields
              shape={w.input_schema}
              button="Start"
              disabled={!w.manual_start || nav.stale}
              submit={(input) =>
                nav.ask({
                  title: "Start workflow",
                  path: "runs",
                  target: w.workflow,
                  effect: "New request in project " + nav.scope.tenant,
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
              title: "Cancel run",
              target: r.run_id,
              path: root + "cancel",
              effect:
                "No new children will start. Existing children can finish.",
              body: {},
            })
          }
        >
          Cancel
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
                title: "Retry failed items",
                target: r.run_id,
                path: root + "reruns",
                effect: group
                  ? "Create a request for failed items only · " +
                    ((r.summary.failed || 0) + (r.summary.timed_out || 0))
                  : "This will create a new linked run.",
                body: { failed_only: group },
              })
            }
          >
            Retry failed items
          </button>
        )}
      {Object.entries(w?.signals || {}).map(([key, shape]) => (
        <details key={key}>
          <summary>Signal · {key}</summary>
          <Fields
            shape={shape as Shape}
            disabled={nav.stale}
            button="Send"
            submit={(payload) =>
              nav.ask({
                title: "Send signal",
                target: r.run_id,
                path: root + "signals",
                body: {
                  signal_type: key,
                  signal_id: crypto.randomUUID(),
                  payload,
                },
                effect:
                  "The signal will be saved until the workflow waits for it.",
              })
            }
          />
        </details>
      ))}
    </div>
  );
}
type Item = Record<string, unknown> & {
  log_storage?: Reply<"getDeployment">["log_storage"];
};
function pretty(v: unknown) {
  return typeof v === "object" ? JSON.stringify(v) : String(v ?? "—");
}
function Schedule({ item, workflows }: { item?: Item; workflows: Workflow[] }) {
  const nav = useNav(),
    [error, set] = useState("");
  return (
    <details>
      <summary>{item ? "Edit" : "New definition"}</summary>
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
              title: "Apply schedule",
              target: String(form.id),
              effect: "Future runs will use the new definition.",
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
            set("Check JSON, workflow and period");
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
          Input JSON
          <input required name="input" />
        </label>
        <label>
          Time zone
          <input
            required
            name="zone"
            defaultValue={String(item?.zone || "UTC")}
          />
        </label>
        <label>
          Type
          <select name="mode" defaultValue={item?.cron ? "cron" : "interval"}>
            <option value="interval">Interval, ms</option>
            <option>cron</option>
            <option value="at">Timestamp ISO</option>
          </select>
        </label>
        <label>
          Period
          <input
            required
            name="period"
            defaultValue={String(item?.cron || item?.interval_ms || "")}
          />
        </label>
        <label>
          Missed runs
          <select name="misfire">
            <option>SKIP</option>
            <option>COALESCE</option>
            <option>CATCH_UP</option>
          </select>
        </label>
        <label>
          Limit
          <input
            name="catch_up"
            type="number"
            min={1}
            max={100}
            defaultValue={1}
          />
        </label>
        <label>
          Overlap
          <select name="overlap">
            <option>LATEST</option>
            <option>SKIP</option>
            <option>PARALLEL</option>
          </select>
        </label>
        {error}
        <button disabled={nav.stale}>Apply</button>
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
            title: "Confirm review",
            effect:
              "Record the outcome without calling again. Revision " +
              item.revision,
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
          fail("Awaiting result JSON");
        }
      }}
    >
      <select
        aria-label="Decision"
        value={decision}
        onChange={(e) => change(e.target.value)}
      >
        <option value="confirm_success">Success</option>
        <option value="confirm_failure">Failure</option>
      </select>
      <label>
        {decision === "confirm_success" ? "Verified result JSON" : "Error code"}
        <input required name="evidence" />
      </label>
      {error}
      <button disabled={nav.stale}>Review</button>
    </form>
  );
}
const queueReasons: Record<string, [string, string]> = {
  LOCK: [
    "Resource lock",
    "Check earlier runs using the same resource and any open reviews.",
  ],
  QUOTA: [
    "Limit reached",
    "Compare occupied slots with the concurrency limit.",
  ],
  DELAY: ["Deferred command", "Wait until the command is due."],
  RATE: ["Rate limit", "Check the next eligible time and rate policy."],
  WINDOW: ["Waiting for a slot", "Check the execution window."],
  UNKNOWN_ROUTE: [
    "Unknown route",
    "Check handler registration, version and queue.",
  ],
  SLEEPING_POOL: [
    "Pool stopped",
    "Check the executor count and wakeup mechanism.",
  ],
  UNAVAILABLE_BUILD: [
    "No matching build",
    "Compare the active build with the worker catalog.",
  ],
  WAITING_SLOT: ["Awaiting dispatch", "Check free slots and queue throughput."],
};

function QueueRows({ rows }: { rows: Item[] }) {
  return (
    <div className={s.queues}>
      <p>
        Age starts when the command becomes eligible. Resource locks apply to
        runs Queuecumber.
      </p>
      <div
        className={s.scroll}
        tabIndex={0}
        role="region"
        aria-label="Queues by pool"
      >
        <table aria-label="Queue diagnostics">
          <thead>
            <tr>
              <th>Queue and pool</th>
              <th>Commands</th>
              <th>Age</th>
              <th>Next due</th>
              <th>Cause and checks</th>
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
                      ? item.age_seconds + " s"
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

function formatBytes(bytes: number) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  while (bytes >= 1024 && unit < units.length - 1) {
    bytes /= 1024;
    unit++;
  }
  return `${Number(bytes.toFixed(2))} ${units[unit]}`;
}

function LogStorage({
  storage,
}: {
  storage: NonNullable<Reply<"getDeployment">["log_storage"]>;
}) {
  const { bytes, max_bytes, active, high, low, evicted, evictions_per_second } =
    storage;
  return (
    <div className={s.logStorage}>
      <strong>Log storage</strong>
      {!max_bytes ? (
        <span>Disabled</span>
      ) : (
        <>
          <span>
            {formatBytes(bytes)} of {formatBytes(max_bytes)} ·{" "}
            {Number(((bytes * 100) / max_bytes).toFixed(1))}%
          </span>
          <progress
            aria-label="Log storage usage"
            value={Math.min(bytes, max_bytes)}
            max={max_bytes}
          />
          <span>
            {active ? "Eviction active" : "Eviction starts at " + high + "%"} ·
            stops at {low}%
          </span>
          <span>
            {evicted.toLocaleString()} buffers evicted
            {evictions_per_second !== undefined && (
              <> · {Number(evictions_per_second.toFixed(1))}/s</>
            )}
          </span>
        </>
      )}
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
        <p role={error ? "alert" : undefined}>{error || "Loading…"}</p>
      ) : !rows.length ? (
        "No entries"
      ) : path === "queues" ? (
        <QueueRows rows={rows} />
      ) : (
        rows.map((item, i) => (
          <div
            className={s.entry}
            key={String(item.run_id || item.id || item.worker_session_id || i)}
          >
            <dl>
              {Object.entries(item)
                .filter(([k]) => k !== "log_storage")
                .map(([k, v]) => (
                  <div key={k}>
                    <dt>
                      {k === "generation"
                        ? "Generation"
                        : k.replaceAll("_", " ")}
                    </dt>
                    <dd>{k.endsWith("_at") ? date(String(v)) : pretty(v)}</dd>
                  </div>
                ))}
            </dl>
            {path === "deployments/cloud" && item.log_storage != null && (
              <LogStorage storage={item.log_storage} />
            )}
            {typeof item.run_id === "string" && (
              <button onClick={() => nav.open(String(item.run_id))}>
                Open
              </button>
            )}
            {path === "reviews" && <Review item={item} />}
            {path === "schedules" && nav.rights.includes("schedules.write") && (
              <>
                <button
                  disabled={nav.stale}
                  onClick={() =>
                    nav.ask({
                      title: "Schedule",
                      target: String(item.id),
                      effect: item.paused
                        ? "Resume creating requests"
                        : "Pause future runs",
                      path:
                        "schedules/" +
                        segment(String(item.id)) +
                        (item.paused ? "/resume" : "/pause"),
                      body: { expected_version: item.version },
                    })
                  }
                >
                  {item.paused ? "Resume" : "Pause"}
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
                        title: "Drain replica",
                        path: "workers/" + item.worker_session_id + "/drain",
                        infra: true,
                        target: String(item.worker_session_id),
                        effect:
                          "New attempts will stop. Generation " +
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
                        title: "Switch build",
                        target: String(item.build_id),
                        infra: true,
                        effect:
                          "Switch group cloud. Generation " +
                          deployment.generation,
                        path: "deployments/cloud/activate",
                        body: {
                          build_id: item.build_id,
                          expected_generation: deployment.generation,
                        },
                      })
                    }
                  >
                    Activate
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
          <List path="audit" title="Project commands" />
        )}
        {nav.infra.includes("audit.read") && (
          <List path="audit" infra title="Infrastructure" />
        )}
      </>
    );
  if (page === 3)
    return (
      <>
        {nav.rights.includes("schedules.write") && (
          <button onClick={() => set(!create)}>Create schedule</button>
        )}
        {create && (
          <section>
            <Schedule workflows={workflows} />
          </section>
        )}
        <List path="schedules" title="Run plan" workflows={workflows} />
      </>
    );
  return (
    <>
      {page === 2 ? (
        <>
          <List path="runs?has_errors=true" title="Failed" />
          <List
            path="runs?view=flat&state=NON_DETERMINISTIC"
            title="History divergence"
          />
          <List
            path="runs?view=flat&state=NEEDS_REVIEW"
            title="Stopped steps and compensations"
          />
          {nav.rights.includes("review.resolve") && (
            <List path="reviews" title="Reviews" />
          )}
          {nav.rights.includes("notifications.read") && (
            <List attention path="notifications" title="Delivery failures" />
          )}
        </>
      ) : (
        <>
          <List infra path="deployments/cloud" title="Active build" />
          <List infra path="limits" title="Limits" />
        </>
      )}
      <List
        infra
        attention={page === 2}
        path="queues"
        title={page === 2 ? "No executor" : "Queues"}
      />
      <List
        infra
        attention={page === 2}
        path="workers"
        title={page === 2 ? "Overdue drain" : "Workers"}
      />
    </>
  );
}
