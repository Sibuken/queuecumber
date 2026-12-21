import { useEffect, useState, lazy, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { MantineProvider, UnstyledButton } from "@mantine/core";
import { useLocalStorage } from "@mantine/hooks";
import {
  ApiError,
  Context,
  request,
  url,
  useNav,
  useRead,
  Paging,
  type Intent,
  type Run,
  type Reply,
  type Session,
  type Scope,
} from "./client";
import { date, duration, reconcile } from "./time";
import { Catalog, Operations, Confirm, RunControls } from "./actions";
import s from "./style.module.css";
const Timeline = lazy(() => import("./Timeline"));
const sessionPath = "/api/v1/session";
const meta = (key: string) =>
  document.querySelector<HTMLMetaElement>('meta[name="qc-' + key + '"]')!
    .content;
const pages = [
  "Runs",
  "Catalog",
  "Attention",
  "Schedules",
  "Infrastructure",
  "Audit",
];
const icons = ["▤", "⊞", "△", "◷", "⬡", "☷"];
function Brand() {
  return (
    <div className={s.brand}>
      <b>Q</b>Queuecumber
    </div>
  );
}
function App() {
  const [user, set] = useState<Session | null>(),
    [error, fail] = useState("");
  const [dark, toggle] = useLocalStorage({
    key: "qc-dark",
    defaultValue: false,
  });
  const load = () =>
    request<Session>(sessionPath)
      .then(set)
      .catch(() => set(null));
  useEffect(() => {
    void load();
    const revoke = () => set(null);
    const poll = setInterval(async () => {
      try {
        if (
          (await (await fetch("/ui-version", { cache: "no-store" })).text()) !==
          meta("release")
        )
          location.reload();
      } catch {}
    }, 5000);
    window.addEventListener("revoked", revoke);
    return () => {
      clearInterval(poll);
      window.removeEventListener("revoked", revoke);
    };
  }, []);
  async function login(form: HTMLFormElement) {
    const token = String(new FormData(form).get("code") || "");
    form.reset();
    try {
      await request(sessionPath, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ token }),
      });
      fail("");
      await load();
    } catch {
      fail("Invalid API key");
    }
  }
  return (
    <MantineProvider
      getStyleNonce={() => meta("nonce")}
      forceColorScheme={dark ? "dark" : "light"}
      withCssVariables={false}
      withGlobalClasses={false}
    >
      <div
        className={s.app}
        data-build={import.meta.env.VITE_UI_REVISION}
        data-theme={dark ? "dark" : "light"}
      >
        {user === undefined ? (
          "Connecting…"
        ) : !user ? (
          <div className={s.login}>
            <form
              onSubmit={(e) => {
                e.preventDefault();
                void login(e.currentTarget);
              }}
            >
              <Brand />
              <h1>Sign in to the dashboard</h1>
              <label>
                API key
                <input
                  name="code"
                  required
                  type="password"
                  autoComplete="off"
                />
              </label>
              <button className={s.primary}>Sign in</button>
              {error && <p role="alert">{error}</p>}
            </form>
          </div>
        ) : (
          <Shell user={user} update={set} theme={() => toggle(!dark)} />
        )}
      </div>
    </MantineProvider>
  );
}
function Shell({
  user,
  update,
  theme,
}: {
  user: Session;
  update: (v: Session | null) => void;
  theme: () => void;
}) {
  const scopes = (user.scopes || []).filter(
    (v) => v.tenant && v.permissions.includes("runs.read"),
  );
  const [index, select] = useState(0);
  const scope = scopes[index] || scopes[0];
  const logout = async () => {
    try {
      await request(sessionPath, {
        method: "DELETE",
        headers: { "X-CSRF-Token": user.csrf },
      });
    } finally {
      update(null);
    }
  };
  if (!scope)
    return (
      <section>
        No available projects <button onClick={logout}>Sign out</button>
      </section>
    );
  return (
    <Workspace
      key={JSON.stringify(scope)}
      {...{ user, scope, theme, update }}
      top={
        <>
          <select
            aria-label="Scope"
            value={index}
            onChange={(e) => select(+e.target.value)}
          >
            {scopes.map((v, i) => (
              <option key={i} value={i}>
                {v.cluster}　/　{v.namespace}　/　{v.tenant}
              </option>
            ))}
          </select>
          <span className={s.grow} />
          <button onClick={theme} aria-label="Theme">
            ◐
          </button>
          <strong>{user.subject}</strong>
          <button onClick={logout}>Sign out</button>
        </>
      }
    />
  );
}
function Workspace({
  user,
  scope,
  top,
  update,
}: {
  user: Session;
  scope: Scope;
  theme: () => void;
  top: React.ReactNode;
  update: (v: Session | null) => void;
}) {
  const [page, show] = useState(0),
    [run, open] = useState(""),
    [revision, tick] = useState(0),
    [stale, offline] = useState(true),
    [sync, last] = useState(""),
    [intent, ask] = useState<Intent>(),
    [notice, say] = useState("");
  const rights = scope.permissions;
  const infra =
    user.scopes?.find(
      (v) =>
        v.cluster === scope.cluster &&
        v.namespace === scope.namespace &&
        !v.tenant,
    )?.permissions || [];
  useEffect(() => {
    let closed = false,
      timer = 0,
      seen = -1;
    const refresh = () => {
      clearTimeout(timer);
      timer = window.setTimeout(() => tick((v) => v + 1), 90);
    };
    const stream = new EventSource(
      url(scope, "events" + (run ? "?run_id=" + run : "")),
    );
    stream.onopen = () => {
      offline(false);
      last(new Date().toISOString());
    };
    stream.onerror = () => {
      offline(true);
      void check();
    };
    for (const type of ["snapshot", "changed", "reset"])
      stream.addEventListener(type, (e) => {
        if (closed) return;
        const data = JSON.parse((e as MessageEvent).data);
        if (
          data.cluster_id !== scope.cluster ||
          data.tenant_id !== scope.tenant
        )
          return;
        if (type === "changed" && run) {
          if (
            data.run_id !== run ||
            reconcile(seen, data.revision) === "ignore"
          )
            return;
          seen = data.revision;
        }
        if (type === "snapshot" && run) seen = data.items[0]?.revision ?? -1;
        last(new Date().toISOString());
        refresh();
      });
    async function check() {
      try {
        const next = await request<Session>(sessionPath);
        if (closed) return;
        if (JSON.stringify(user.scopes) !== JSON.stringify(next.scopes)) {
          stream.close();
          update(next);
          return;
        }
        if (stream.readyState === EventSource.CLOSED) {
          offline(true);
          return;
        }
        if (stream.readyState === EventSource.OPEN && !document.hidden)
          refresh();
      } catch (e) {
        if (!closed && e instanceof ApiError && e.status === 401) {
          stream.close();
          update(null);
        }
      }
    }
    const poll = setInterval(check, 5000);
    document.addEventListener("visibilitychange", refresh);
    return () => {
      closed = true;
      stream.close();
      clearInterval(poll);
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", refresh);
    };
  }, [run, scope, user, update]);
  function navigate(i: number) {
    show(i);
    open("");
    say("");
    ask(undefined);
  }
  const nav = {
    scope,
    rights,
    infra,
    stale,
    revision,
    open: (id: string) => {
      open(id);
      show(0);
      say("");
    },
    ask,
  };
  return (
    <Context.Provider value={nav}>
      <div className={s.layout}>
        <aside>
          <Brand />
          <small>WORKSPACE</small>
          {pages.map((name, i) => (
            <UnstyledButton
              key={name}
              data-active={page === i}
              onClick={() => navigate(i)}
            >
              <i aria-hidden="true">{icons[i]}</i>
              {name}
            </UnstyledButton>
          ))}
          <div className={s.grow} />
          <small>QUEUECUMBER　 /　 API V1</small>
        </aside>
        <main>
          <header>{top}</header>
          <article>
            <div className={s.heading}>
              <div>
                <small>
                  {scope.cluster}　 /　 {scope.tenant}
                </small>
                <h1>{run ? "Run details" : pages[page]}</h1>
              </div>
              <div className={s.sync} data-off={stale}>
                {stale ? "Offline · actions disabled" : "Online"} · {date(sync)}
              </div>
            </div>
            {notice && <p role="status">{notice}</p>}
            {run ? (
              <Card key={run} id={run} />
            ) : page === 0 ? (
              <Runs />
            ) : page === 1 ? (
              <Catalog />
            ) : (
              <Operations key={page} page={page} />
            )}
          </article>
        </main>
      </div>
      {intent && (
        <Confirm
          intent={intent}
          csrf={user.csrf}
          close={(msg) => {
            ask(undefined);
            say(msg);
            tick((v) => v + 1);
          }}
        />
      )}
    </Context.Provider>
  );
}
function State({ v }: { v: string }) {
  return (
    <span className={s.state} data-status={v}>
      {v}
    </span>
  );
}
function Runs({
  parent = "",
  initial = false,
}: {
  parent?: string;
  initial?: boolean;
}) {
  const nav = useNav();
  const [prefs, save] = useLocalStorage({
    key: "qc-view",
    defaultValue: { flat: false, errors: false },
    getInitialValueInEffect: false,
  });
  const flat = !parent && prefs.flat,
    errors = parent ? initial : prefs.errors;
  const [filters, set] = useState(""),
    [expanded, expand] = useState(""),
    [stack, paginate] = useState<string[]>([]);
  const query = new URLSearchParams(filters);
  query.set("view", parent ? "children" : flat ? "flat" : "roots");
  if (parent) query.set("parent_run_id", parent);
  if (errors) query.set("has_errors", "true");
  if (stack.length) query.set("cursor", stack.at(-1)!);
  const { data, error } = useRead<Reply<"listRuns">>("runs?" + query);
  const change = (settings: typeof prefs) => {
    save(settings);
    paginate([]);
    expand("");
  };
  return (
    <>
      {!parent && (
        <div className={s.filters}>
          <div className={s.switch}>
            <button
              aria-pressed={!flat}
              onClick={() => change({ ...prefs, flat: false })}
            >
              Requests
            </button>
            <button
              aria-pressed={flat}
              onClick={() => change({ ...prefs, flat: true })}
            >
              Flat list
            </button>
          </div>
          <button
            aria-pressed={errors}
            onClick={() => change({ ...prefs, errors: !errors })}
          >
            Failed
          </button>
          <form
            onSubmit={(e) => {
              e.preventDefault();
              const p = new URLSearchParams();
              new FormData(e.currentTarget).forEach((v, k) => {
                if (v)
                  p.set(
                    k,
                    k === "since" || k === "until"
                      ? new Date(String(v)).toISOString()
                      : String(v),
                  );
              });
              set(p.toString());
              paginate([]);
            }}
          >
            <input
              name="workflow"
              placeholder="Name workflow"
              aria-label="Workflow"
            />
            <select name="state" aria-label="Status">
              <option value="">All statuses</option>
              {"RUNNING QUEUED WAITING NEEDS_REVIEW FAILED SUCCEEDED CANCELLED TIMED_OUT NON_DETERMINISTIC CANCELLING"
                .split(" ")
                .map((v) => (
                  <option key={v}>{v}</option>
                ))}
            </select>
            <details>
              <summary>Period</summary>
              <div>
                <label>
                  From
                  <input name="since" type="datetime-local" />
                </label>
                <label>
                  Until
                  <input name="until" type="datetime-local" />
                </label>
              </div>
            </details>
            <button>Apply</button>
          </form>
        </div>
      )}
      <section className={parent ? s.nested : ""}>
        {!data ? (
          <p>{error || "Loading…"}</p>
        ) : data.items.length === 0 ? (
          <p>No runs match the selected filters</p>
        ) : (
          <div className={s.scroll}>
            <table>
              <thead>
                <tr>
                  <th>Workflow and ID</th>
                  <th>Status</th>
                  <th>Queue</th>
                  <th>Start</th>
                  <th>Duration</th>
                  <th>Resources</th>
                </tr>
              </thead>
              {data.items.map((r) => (
                <tbody key={r.run_id}>
                  <tr data-testid={parent ? "child" : undefined}>
                    <td>
                      <div className={s.row}>
                        {!!Object.keys(r.summary).length && (
                          <button
                            aria-label={
                              expanded === r.run_id ? "Collapse" : "Expand"
                            }
                            onClick={() =>
                              expand(expanded === r.run_id ? "" : r.run_id)
                            }
                          >
                            {expanded === r.run_id ? "−" : "+"}
                          </button>
                        )}
                        <button
                          className={s.link}
                          aria-label="Open"
                          onClick={() => nav.open(r.run_id)}
                        >
                          {r.workflow}
                          <code>{r.run_id.slice(0, 12)}</code>
                        </button>
                      </div>
                    </td>
                    <td>
                      <State v={r.state} />
                      <small>{r.wait_reason}</small>
                    </td>
                    <td>{r.queue}</td>
                    <td>{date(r.started_at || r.created_at)}</td>
                    <td>
                      {r.started_at
                        ? duration(
                            (r.closed_at
                              ? Date.parse(r.closed_at)
                              : Date.parse(data.as_of)) -
                              Date.parse(r.started_at),
                          )
                        : "—"}
                    </td>
                    <td>
                      <Counts run={r} />
                    </td>
                  </tr>
                  {expanded === r.run_id && (
                    <tr>
                      <td colSpan={6}>
                        <Runs parent={r.run_id} initial={errors} />
                      </td>
                    </tr>
                  )}
                </tbody>
              ))}
            </table>
          </div>
        )}
        <Paging
          next={data?.next_cursor}
          go={(c) => paginate([...stack, c])}
          back={stack.length ? () => paginate(stack.slice(0, -1)) : undefined}
        />
      </section>
    </>
  );
}
function Counts({ run }: { run: Run }) {
  return (
    <div className={s.counts}>
      {Object.entries(run.summary).map(([k, n]) => (
        <span key={k} data-kind={k}>
          {k === "succeeded" ? "✓" : k === "failed" ? "×" : k} {n}
        </span>
      ))}
    </div>
  );
}
function Card({ id }: { id: string }) {
  const nav = useNav(),
    path = "runs/" + id;
  const [tab, select] = useState("Graph");
  const { data: r, error } = useRead<Run>(path);
  return (
    <>
      <button onClick={() => nav.open("")}>← All runs</button>
      {r ? (
        <>
          <section className={s.card}>
            <div className={s.row}>
              <h2>{r.workflow}</h2>
              <State v={r.state} />
              <Counts run={r} />
            </div>
            <code>{id}</code>
            <p>
              Revision {r.revision} · {r.queue} · {date(r.started_at)}{" "}
              {r.wait_reason}{" "}
              {r.next_wake_at && " until " + date(r.next_wake_at)}
            </p>
            {r.parent_run_id && (
              <button onClick={() => nav.open(r.parent_run_id!)}>
                Go to parent
              </button>
            )}
            {r.source_run && (
              <button onClick={() => nav.open(r.source_run!)}>
                Original request
              </button>
            )}
            <RunControls run={r} />
          </section>
          <div className={s.row}>
            {[
              "Graph",
              "History",
              "Children",
              ...(nav.rights.includes("inputs.read") ? ["Input"] : []),
              ...(nav.rights.includes("results.read") ? ["Result"] : []),
            ].map((t) => (
              <button
                key={t}
                aria-pressed={tab === t}
                onClick={() => select(t)}
              >
                {t}
              </button>
            ))}
          </div>
          {tab === "Graph" ? (
            <Suspense fallback="Loading graph…">
              <Timeline run={r} />
            </Suspense>
          ) : tab === "Children" ? (
            <Runs parent={id} />
          ) : (
            <Detail
              key={tab}
              path={
                path +
                "/" +
                (tab === "History"
                  ? "history"
                  : tab === "Input"
                    ? "input"
                    : "result")
              }
            />
          )}
        </>
      ) : (
        <p>{error || "Loading…"}</p>
      )}
    </>
  );
}
function Detail({ path }: { path: string }) {
  const [stack, set] = useState<string[]>([]);
  const { data, error } = useRead<{
    items?: Record<string, unknown>[];
    value?: unknown;
    next_cursor?: string;
  }>(path + (stack.length ? "?cursor=" + stack.at(-1) : ""));
  return (
    <section>
      {data
        ? data.items?.map((item) => (
            <p key={String(item.seq)}>
              #{String(item.seq)}　{date(String(item.occurred_at))}　
              <strong>{String(item.kind)}</strong> {String(item.step_id || "")}{" "}
              <code>{String(item.attempt_id || "")}</code>
            </p>
          )) || <pre>{JSON.stringify(data.value, null, 2)}</pre>
        : error || "Loading…"}
      <Paging
        next={data?.next_cursor}
        go={(c) => set([...stack, c])}
        back={stack.length ? () => set(stack.slice(0, -1)) : undefined}
      />
    </section>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
