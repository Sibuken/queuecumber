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
  type Scope,
} from "./client";
import { EmptyAttention, type SectionPage, type RunIssue } from "./Sections";
import type { Shape } from "./input";
import { date } from "./time";
import s from "./style.module.css";

type Command = { intent: Intent; key: string; body: string };

export function useCommands(
  scope: Scope,
  csrf: string,
  stale: boolean,
  done: (msg: string) => void,
) {
  const [dialog, show] = useState<Command>();
  const [waiting, setWaiting] = useState(false);
  const [error, fail] = useState("");
  const [uncertain, retry] = useState(false);
  const active = useRef<AbortController | null>(null);
  useEffect(() => () => active.current?.abort(), []);

  function close(msg: string) {
    show(undefined);
    fail("");
    retry(false);
    done(msg);
  }

  function ask(intent: Intent) {
    if (stale || active.current || dialog) return;
    const command = {
      intent,
      key: crypto.randomUUID(),
      body: JSON.stringify(intent.body),
    };
    if (intent.path === "runs") void send(command);
    else show(command);
  }

  async function send(command: Command) {
    if (stale || active.current) return;
    const { intent, key, body } = command;
    const controller = new AbortController();
    active.current = controller;
    setWaiting(true);
    fail("");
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
        signal: controller.signal,
      });
      intent.onSuccess?.();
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
      if (controller.signal.aborted) return;
      if (e instanceof ApiError && e.status < 500) {
        const message = e.message + " · " + e.code;
        if (intent.onReject) {
          close("");
          intent.onReject(message);
          return;
        }
        if (e.status === 409) {
          close(message);
          return;
        }
        retry(false);
        fail(message);
      } else {
        show(command);
        retry(true);
        fail("Outcome unknown. Key saved " + key);
      }
    } finally {
      active.current = null;
      setWaiting(false);
    }
  }
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const element = ref.current;
    element?.showModal();
    return () => element?.close();
  }, [dialog]);

  const confirmation = dialog && (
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
          void send(dialog);
        }}
      >
        <h2>{dialog.intent.title}</h2>
        <code>{dialog.intent.target}</code>
        <p>{dialog.intent.effect}</p>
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
  return { ask, confirmation, waiting };
}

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
      <p>Age starts when the command becomes eligible.</p>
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
  const percent = max_bytes ? (bytes * 100) / max_bytes : 0;
  return (
    <div className={s.logStorage}>
      {!max_bytes ? (
        <strong>Log storage is disabled.</strong>
      ) : (
        <>
          <strong>
            {formatBytes(bytes)} of {formatBytes(max_bytes)} ·{" "}
            {percent > 0 && percent < 0.1 ? "<0.1" : Number(percent.toFixed(1))}
            %
          </strong>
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

function Workers({ rows, attention }: { rows: Item[]; attention: boolean }) {
  const nav = useNav();
  const [drained, setDrained] = useState(false);
  const completed = rows.filter((item) => item.state === "DRAINED");
  const current = rows.filter((item) => item.state !== "DRAINED");
  const visible = drained ? completed : current;
  const deployment = useRead<{ generation: number }>(
    !drained &&
      nav.infra.includes("deployments.read") &&
      (nav.infra.includes("workers.drain") ||
        nav.infra.includes("deployments.activate"))
      ? "deployments/cloud"
      : "",
    true,
  ).data;
  return (
    <>
      {!attention && (
        <div className={s.tabs} role="group" aria-label="Worker sessions">
          <button aria-pressed={!drained} onClick={() => setDrained(false)}>
            Current ({current.length})
          </button>
          <button aria-pressed={drained} onClick={() => setDrained(true)}>
            Drained ({completed.length})
          </button>
        </div>
      )}
      {!visible.length && (
        <p className={s.emptyList}>
          {drained
            ? "No drained sessions."
            : "No sessions are serving or draining."}
        </p>
      )}
      {visible.map((item) => {
        const slots = Object.entries(item.slots ?? {});
        return (
          <div key={String(item.worker_session_id)} className={s.entry}>
            <div className={s.workerHeader}>
              <span className={s.state} data-status={String(item.state)}>
                {String(item.state)}
              </span>
              <strong>Build {String(item.build_id)}</strong>
              <span>Queue {String(item.queue)}</span>
            </div>
            <dl className={s.workerDetails}>
              <div>
                <dt>Worker session ID</dt>
                <dd>
                  <code>{String(item.worker_session_id)}</code>
                </dd>
              </div>
              {!drained && (
                <>
                  <div>
                    <dt>Active</dt>
                    <dd>{pretty(item.active)}</dd>
                  </div>
                  <div>
                    <dt>Ready</dt>
                    <dd>{pretty(item.ready)}</dd>
                  </div>
                  <div>
                    <dt>Draining</dt>
                    <dd>{pretty(item.draining)}</dd>
                  </div>
                  <div>
                    <dt>Slots by pool</dt>
                    <dd>
                      {slots.length
                        ? slots.map(([pool, n]) => (
                            <span key={pool}>
                              {pool} <b>{String(n)}</b>
                            </span>
                          ))
                        : "—"}
                    </dd>
                  </div>
                </>
              )}
              {typeof item.draining_at === "string" && (
                <div>
                  <dt>Drain started</dt>
                  <dd>{date(item.draining_at)}</dd>
                </div>
              )}
              {item.overdue === true && (
                <div>
                  <dt>Deadline</dt>
                  <dd className={s.overdue}>Overdue</dd>
                </div>
              )}
            </dl>
            {!drained && deployment && (
              <div className={s.workerActions}>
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
              </div>
            )}
          </div>
        );
      })}
    </>
  );
}

function Limits({ rows }: { rows: Item[] }) {
  return (
    <div className={s.limits}>
      {rows.map(({ name, used, capacity }, index) => (
        <div key={index}>
          <strong>{String(name)}</strong>
          <span>
            {String(used)} of {String(capacity)} slots used
          </span>
          {Number(capacity) > 0 && (
            <progress
              aria-label={String(name)}
              max={Number(capacity)}
              value={Number(used)}
            />
          )}
        </div>
      ))}
    </div>
  );
}

export function List({
  section,
  workflows = [],
}: {
  section?: Exclude<SectionPage, RunIssue>;
  workflows?: Workflow[];
}) {
  const nav = useNav();
  const path = section?.path ?? "schedules";
  const title = section?.title ?? "Run plan";
  const attention = section?.group === "Attention";
  const { data, error } = useRead<{ items?: Item[] } & Item>(
    path,
    section?.infra,
  );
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
    <section aria-label={title}>
      {!section && <h2 className={s.listTitle}>{title}</h2>}
      {!data ? (
        <p role={error ? "alert" : undefined}>{error || "Loading…"}</p>
      ) : title === "Log storage" ? (
        data.log_storage ? (
          <LogStorage storage={data.log_storage} />
        ) : (
          <p>{section?.empty}</p>
        )
      ) : !rows.length ? (
        attention ? (
          <EmptyAttention message={section.empty} />
        ) : (
          <p className={s.emptyList}>{section?.empty ?? "No entries"}</p>
        )
      ) : path === "workers" ? (
        <Workers rows={rows} attention={attention} />
      ) : path === "limits" ? (
        <Limits rows={rows} />
      ) : path === "queues" ? (
        <QueueRows rows={rows} />
      ) : (
        rows.map((item, i) => (
          <div
            className={s.entry}
            key={String(item.run_id || item.id || item.worker_session_id || i)}
          >
            <dl className={s.properties}>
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
          </div>
        ))
      )}
    </section>
  );
}
export function Schedules() {
  const nav = useNav(),
    [create, set] = useState(false);
  const workflows =
    useRead<Reply<"listWorkflows">>("workflows?limit=200").data?.items || [];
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
      <List workflows={workflows} />
    </>
  );
}
