import { useDashboard, CapacityView } from "./Dashboard";
import {
  useLocation,
  changeLocation,
  validId,
  runFilters,
  shareLink,
  pinView,
  localTime,
} from "./navigation";
import { useEffect, useState, useRef, lazy, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { MantineProvider, UnstyledButton } from "@mantine/core";
import { useLocalStorage, useMediaQuery } from "@mantine/hooks";
import {
  ApiError,
  Context,
  request,
  url,
  useNav,
  useRead,
  Paging,
  type Run,
  type Reply,
  type Session,
  type Scope,
} from "./client";
import { date, duration, reconcile } from "./time";
import { Catalog } from "./Catalog";
import {
  counter,
  SectionMenu,
  sections,
  EmptyAttention,
  type Section,
  type SectionPage,
  type RunIssue,
} from "./Sections";
import { Schedules } from "./Schedules";
import { List, useCommands, RunControls } from "./actions";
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
] as const;
type Page = (typeof pages)[number];
const icons = [
  "M4 5h16M4 19h16M4 12h4l3-4 3 8 3-4h3",
  "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  "M12 3 2 20h20L12 3ZM12 9v4m0 3v.5",
  "M5 5h14a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V7a2 2 0 0 1 2-2ZM7 3v4m10-4v4M3 10h18M7 14h3m4 0h3m-10 3h3",
  "M3 4h18v6H3zM3 14h18v6H3zM6 7h1m-1 10h1",
];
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
  const route = useLocation();
  const index = route.has("cluster")
    ? scopes.findIndex(
        (v) =>
          v.cluster === route.get("cluster") &&
          v.namespace === route.get("namespace") &&
          v.tenant === route.get("tenant"),
      )
    : 0;
  const scope = scopes[index];
  useEffect(() => {
    const saved = history.scrollRestoration;
    history.scrollRestoration = "manual";
    return () => {
      history.scrollRestoration = saved;
    };
  }, []);
  const logout = async () => {
    try {
      await request(sessionPath, {
        method: "DELETE",
        headers: { "X-CSRF-Token": user.csrf },
      });
    } finally {
      history.replaceState(null, "", location.pathname);
      update(null);
    }
  };
  if (!scope)
    return (
      <section>
        {scopes.length ? (
          <>
            <p>Project unavailable for this API key</p>
            <button
              onClick={() => changeLocation(scopes[0], { page: "Runs" }, true)}
            >
              Open my project
            </button>
          </>
        ) : (
          "No available projects"
        )}{" "}
        <button onClick={logout}>Sign out</button>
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
            onChange={(e) =>
              changeLocation(scopes[+e.target.value], { page: "Runs" }, true)
            }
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
  const route = useLocation();
  const [expanded, expand] = useState<Section>(),
    [selected, choose] = useState<Partial<Record<Section, SectionPage>>>({}),
    [revision, tick] = useState(0),
    [stale, offline] = useState(true),
    [sync, last] = useState(""),
    [notice, say] = useState("");

  const { ask, confirmation, waiting } = useCommands(
    scope,
    user.csrf,
    stale,
    (msg) => {
      say(msg);
      tick((v) => v + 1);
    },
  );
  const rights = scope.permissions;
  const infra =
    user.scopes?.find(
      (v) =>
        v.cluster === scope.cluster &&
        v.namespace === scope.namespace &&
        !v.tenant,
    )?.permissions || [];
  const narrow = useMediaQuery("(max-width: 850px)");
  const groups = sections(rights, infra);
  const isSection = (name: Page): name is Section => name in groups;
  const page =
    pages.find(
      (name) =>
        name === route.get("page") && (!isSection(name) || groups[name].length),
    ) ?? "Runs";
  const run =
    page === "Runs" || page === "Attention" ? validId(route.get("run")) : "";
  const group = isSection(page) ? page : undefined;
  useEffect(() => {
    expand(group);
  }, [group, run]);
  const items: readonly SectionPage[] = group ? groups[group] : [];
  const current =
    group &&
    (items.find((item) => item.title === route.get("section")) ?? items[0]);
  const { counts, pools } = useDashboard(
    scope,
    group === "Attention" && (narrow || expanded === group),
    current?.path === "capacity",
  );
  function selectPage(name: Section, item: SectionPage) {
    choose((prev) => ({ ...prev, [name]: item }));
    expand(name);
    navigate(name, item);
  }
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
  function navigate(name: Page, item?: SectionPage) {
    const section = isSection(name)
      ? (item ?? (group === name ? current : selected[name]) ?? groups[name][0])
      : undefined;
    changeLocation(scope, {
      page: name,
      section: section?.title,
      run: undefined,
      tab: undefined,
      attempt: undefined,
    });
    say("");
  }
  const nav = {
    scope,
    rights,
    infra,
    stale,
    revision,
    open: (id: string) => {
      changeLocation(scope, { run: id, tab: undefined, attempt: undefined });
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
          {pages.map((name, i) => {
            const section = isSection(name) ? name : undefined;
            if (section && !groups[section].length) return null;
            const tree = section && !narrow;
            return (
              <div className={s.navItem} key={name}>
                {name === "Infrastructure" && <small>OPERATIONS</small>}
                <UnstyledButton
                  aria-current={page === name && !tree ? "page" : undefined}
                  aria-expanded={tree ? expanded === name : undefined}
                  aria-controls={tree ? name + "-pages" : undefined}
                  data-active={page === name}
                  onClick={() => {
                    if (tree && page === name && !run && expanded === name) {
                      expand(undefined);
                      return;
                    }
                    expand(section);
                    navigate(name);
                  }}
                >
                  <svg
                    width="18"
                    height="18"
                    viewBox="0 0 24 24"
                    fill="none"
                    stroke="currentColor"
                    strokeWidth="1.7"
                    strokeLinecap="round"
                    strokeLinejoin="round"
                    aria-hidden="true"
                  >
                    <path d={icons[i]} />
                  </svg>
                  {name}
                  {tree && <span className={s.disclosure} aria-hidden="true" />}
                </UnstyledButton>
                {section && !narrow && (
                  <SectionMenu
                    counts={counts}
                    group={section}
                    items={groups[section]}
                    active={page === section ? current : undefined}
                    select={(item) => selectPage(section, item)}
                    expanded={expanded === section}
                  />
                )}
              </div>
            );
          })}
          <div className={s.grow} />
          <small>QUEUECUMBER · API V1</small>
        </aside>
        <main>
          <header>{top}</header>
          <article>
            <div className={s.heading}>
              <div>
                {run ? (
                  <button className={s.back} onClick={() => nav.open("")}>
                    {current ? "← " + current.title : "← All runs"}
                  </button>
                ) : current ? (
                  <>
                    <div className={s.breadcrumb}>{group}</div>
                    <h1>{current.title}</h1>
                  </>
                ) : (
                  <h1>{page}</h1>
                )}
              </div>
              <div className={s.row}>
                <div className={s.sync} data-off={stale}>
                  {stale ? "Offline · actions disabled" : "Online"} ·{" "}
                  {date(sync)}
                </div>
                {!run && page === "Runs" && rights.includes("runs.start") && (
                  <button
                    className={s.primary}
                    onClick={() => navigate("Catalog")}
                  >
                    Run workflow →
                  </button>
                )}
              </div>
            </div>
            {group && current && !run && (
              <>
                {narrow && (
                  <label className={s.sectionPicker}>
                    {group} page
                    <select
                      value={current.title}
                      onChange={(event) =>
                        selectPage(group, items[event.target.selectedIndex])
                      }
                    >
                      {items.map((item) => (
                        <option key={item.title} value={item.title}>
                          {item.title}
                          {counter(item, counts) &&
                            " (" + counter(item, counts) + ")"}
                        </option>
                      ))}
                    </select>
                  </label>
                )}
                <p className={s.sectionHint}>{current.hint}</p>
              </>
            )}
            {notice && <p role="status">{notice}</p>}
            {run ? (
              <Card key={run} id={run} />
            ) : page === "Runs" ? (
              <Runs key={location.hash} />
            ) : page === "Catalog" ? (
              <Catalog waiting={waiting} />
            ) : current ? (
              current.path === "runs" ? (
                <Runs key={current.title} issue={current} />
              ) : current.path === "capacity" ? (
                <CapacityView {...pools} />
              ) : (
                <List key={current.title} section={current} />
              )
            ) : (
              <Schedules />
            )}
          </article>
        </main>
      </div>
      {confirmation}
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
  parent,
  initial,
  issue,
}: {
  parent?: string;
  initial?: boolean;
  issue?: RunIssue;
}) {
  const nav = useNav();
  const route = useLocation();
  const filters = !parent && !issue ? runFilters(route) : "";
  const [prefs, save] = useLocalStorage({
    key: "qc-view",
    defaultValue: { flat: false, errors: false },
    getInitialValueInEffect: false,
  });
  const flat = issue
    ? "state" in issue
    : !parent &&
      (route.has("view") ? route.get("view") === "flat" : prefs.flat);
  const errors = issue
    ? !flat
    : parent
      ? initial
      : route.has("errors")
        ? route.get("errors") === "1"
        : prefs.errors;
  const listKey = parent ?? "root";
  const saved = history.state?.lists?.[listKey];
  const [expanded, setExpanded] = useState<string>(saved?.expanded ?? ""),
    [stack, setStack] = useState<string[]>(saved?.stack ?? []);
  function remember(expanded: string, stack: string[]) {
    history.replaceState(
      {
        ...history.state,
        lists: { ...history.state?.lists, [listKey]: { expanded, stack } },
      },
      "",
    );
    setExpanded(expanded);
    setStack(stack);
  }
  const expand = (id: string) => remember(id, stack);
  const paginate = (pages: string[]) => remember("", pages);
  const applied = new URLSearchParams(filters);
  const query = new URLSearchParams(applied);
  for (const key of ["since", "until"]) {
    const value = applied.get(key);
    if (value) query.set(key, new Date(value).toISOString());
  }
  query.set("view", parent ? "children" : flat ? "flat" : "roots");
  if (issue && "state" in issue) query.set("state", issue.state);
  if (parent) query.set("parent_run_id", parent);
  if (errors) query.set("has_errors", "true");
  if (stack.length) query.set("cursor", stack.at(-1)!);
  const { data, error } = useRead<Reply<"listRuns">>("runs?" + query);
  const position = useRef(
    history.state?.scroll || history.state?.listScroll || 0,
  );
  useEffect(() => {
    if (!data || !position.current || parent) return;
    const top = position.current;
    position.current = 0;
    window.scrollTo(0, top);
    if (window.scrollY < top && expanded) {
      const observer = new ResizeObserver(() => {
        window.scrollTo(0, top);
        if (window.scrollY >= top) observer.disconnect();
      });
      observer.observe(document.body);
      const timer = window.setTimeout(() => observer.disconnect(), 2000);
      return () => {
        observer.disconnect();
        window.clearTimeout(timer);
      };
    }
  }, [data, parent, expanded]);
  const change = (settings: typeof prefs, form = applied) => {
    pinView(nav.scope, flat, !!errors);
    save(settings);
    changeLocation(nav.scope, {
      workflow: form.get("workflow") ?? undefined,
      state: form.get("state") ?? undefined,
      since: form.get("since") ?? undefined,
      until: form.get("until") ?? undefined,
      view: settings.flat ? "flat" : "roots",
      errors: settings.errors ? "1" : "0",
    });
  };
  return (
    <>
      {!parent && !issue && (
        <div className={s.filters}>
          <div className={s.switch}>
            <button
              aria-pressed={!flat}
              onClick={() => change({ errors: !!errors, flat: false })}
            >
              Requests
            </button>
            <button
              aria-pressed={flat}
              onClick={() => change({ errors: !!errors, flat: true })}
            >
              Flat list
            </button>
          </div>
          <button
            aria-pressed={errors}
            onClick={() => change({ flat, errors: !errors })}
          >
            With errors
          </button>
          <form
            key={filters}
            onReset={() => {
              change({ flat, errors: false }, new URLSearchParams());
            }}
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
              change({ flat, errors: !!errors }, p);
            }}
          >
            <input
              name="workflow"
              defaultValue={applied.get("workflow") ?? ""}
              placeholder="Workflow name"
              aria-label="Workflow"
            />
            <select
              name="state"
              aria-label="Status"
              defaultValue={applied.get("state") ?? ""}
            >
              <option value="">All statuses</option>
              {"RUNNING QUEUED WAITING NEEDS_REVIEW FAILED SUCCEEDED CANCELLED TIMED_OUT NON_DETERMINISTIC CANCELLING"
                .split(" ")
                .map((v) => (
                  <option key={v}>{v}</option>
                ))}
            </select>
            <details>
              <summary>
                {applied.has("since") || applied.has("until")
                  ? "Period set"
                  : "Period"}
              </summary>
              <div>
                <label>
                  From
                  <input
                    name="since"
                    type="datetime-local"
                    defaultValue={localTime(applied.get("since"))}
                  />
                </label>
                <label>
                  Until
                  <input
                    name="until"
                    type="datetime-local"
                    defaultValue={localTime(applied.get("until"))}
                  />
                </label>
              </div>
            </details>
            <button>Apply</button>
            {(filters || errors) && (
              <button type="reset" className={s.clear}>
                Clear filters
              </button>
            )}
          </form>
        </div>
      )}
      <section className={parent ? s.nested : s.runList}>
        {parent && <h3>{errors ? "Children with errors" : "Child runs"}</h3>}
        {!data ? (
          <p>{error || "Loading…"}</p>
        ) : data.items.length === 0 ? (
          issue ? (
            <EmptyAttention message={issue.empty} />
          ) : (
            <p>No runs match the selected filters</p>
          )
        ) : (
          <div className={s.scroll}>
            <table aria-label={parent ? "Children" : "Workflow runs"}>
              <thead>
                <tr>
                  <th>Workflow and ID</th>
                  <th>Status</th>
                  <th>Queue</th>
                  <th>Start</th>
                  <th>Duration</th>
                  <th>Child outcomes</th>
                </tr>
              </thead>
              {data.items.map((r) => (
                <tbody key={r.run_id}>
                  <tr
                    data-testid={parent ? "child" : undefined}
                    data-run={r.state}
                    data-errors={r.has_errors}
                  >
                    <td>
                      <div className={s.row}>
                        {!!Object.keys(r.summary).length && (
                          <button
                            aria-expanded={expanded === r.run_id}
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
                          <code title={r.run_id}>{r.run_id.slice(0, 12)}</code>
                        </button>
                      </div>
                    </td>
                    <td>
                      <State v={r.state} />
                      <small>{r.wait_reason}</small>
                    </td>
                    <td data-label="Queue">
                      <span className={s.queueName}>{r.queue}</span>
                    </td>
                    <td data-label={r.started_at ? "Started" : "Created"}>
                      {date(r.started_at || r.created_at)}
                    </td>
                    <td data-label="Duration">
                      {r.started_at
                        ? duration(
                            (r.closed_at
                              ? Date.parse(r.closed_at)
                              : Date.parse(data.as_of)) -
                              Date.parse(r.started_at),
                          )
                        : "—"}
                    </td>
                    <td data-label="Children">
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
          {n} {k.replaceAll("_", " ")}
        </span>
      ))}
    </div>
  );
}
function CopyLink() {
  const { scope } = useNav();
  const [label, set] = useState("Copy link");
  return (
    <button
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(shareLink(scope));
          set("Link copied");
        } catch {
          set("Copy URL from address bar");
        }
        window.setTimeout(() => set("Copy link"), 2200);
      }}
    >
      {label}
    </button>
  );
}
function Card({ id }: { id: string }) {
  const nav = useNav(),
    path = "runs/" + id;
  const route = useLocation();
  const tabs = [
    "Graph",
    "History",
    "Children",
    ...(nav.rights.includes("inputs.read") ? ["Input"] : []),
    ...(nav.rights.includes("results.read") ? ["Result"] : []),
  ];
  const tab =
    [...tabs, "Failed children"].find((t) => t === route.get("tab")) ?? "Graph";
  function select(tab: string, attempt?: string) {
    changeLocation(nav.scope, { tab, attempt });
  }
  const { data: r, error } = useRead<Run>(path);
  return (
    <>
      {r ? (
        <>
          <section
            className={s.card}
            data-run={r.state}
            data-errors={r.has_errors}
          >
            <div className={s.runHeading}>
              <div>
                <div className={s.runTitle}>
                  <h1>{r.workflow}</h1>
                  <State v={r.state} />
                </div>
                <code>{id}</code>
              </div>
              <div className={s.row}>
                <CopyLink />
                <RunControls run={r} />
              </div>
            </div>
            <dl className={s.metadata}>
              <div>
                <dt>Queue</dt>
                <dd>{r.queue}</dd>
              </div>
              <div>
                <dt>{r.started_at ? "Started" : "Created"}</dt>
                <dd>{date(r.started_at ?? r.created_at)}</dd>
              </div>
              <div>
                <dt>{r.next_wake_at ? "Next wake" : "Finished"}</dt>
                <dd>{date(r.next_wake_at ?? r.closed_at)}</dd>
              </div>
              <div>
                <dt>Revision · version</dt>
                <dd>
                  Revision {r.revision} · v{r.version}
                </dd>
              </div>
            </dl>
            {r.last_failure && (
              <div className={s.failure}>
                <div>
                  <strong>
                    Latest error · {r.last_failure.step_id || "Workflow"}
                  </strong>
                  <code>{r.last_failure.error_code}</code>
                  {r.last_failure.retry_at && (
                    <span>Next retry · {date(r.last_failure.retry_at)}</span>
                  )}
                </div>
                <button
                  onClick={() => select("Graph", r.last_failure!.attempt_id)}
                >
                  View attempt
                </button>
              </div>
            )}
            {r.wait_reason && <p>Waiting · {r.wait_reason}</p>}
            {Object.keys(r.summary).length > 0 && (
              <div className={s.outcomes}>
                <strong>Child outcomes</strong>
                <Counts run={r} />
                {r.summary.failed || r.summary.timed_out ? (
                  <button onClick={() => select("Failed children")}>
                    View failed children
                  </button>
                ) : null}
              </div>
            )}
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
          </section>
          <div className={s.tabs} role="group" aria-label="Run information">
            {tabs.map((t) => (
              <button
                key={t}
                aria-pressed={
                  tab === t || (tab === "Failed children" && t === "Children")
                }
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
          ) : tab === "Children" || tab === "Failed children" ? (
            <>
              {tab === "Failed children" && (
                <button onClick={() => select("Children")}>
                  Show all children
                </button>
              )}
              <Runs key={tab} parent={id} initial={tab === "Failed children"} />
            </>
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
      {!data ? (
        error || "Loading…"
      ) : data.items ? (
        data.items.length ? (
          <ol aria-label="Run history" className={s.history}>
            {data.items.map((item) => (
              <li key={String(item.seq)} data-event={String(item.kind)}>
                <code>#{String(item.seq)}</code>
                <div>
                  <strong>{String(item.kind)}</strong>
                  {item.step_id ? (
                    <span className={s.queueName}>{String(item.step_id)}</span>
                  ) : null}
                  {item.attempt_id ? (
                    <code>{String(item.attempt_id)}</code>
                  ) : null}
                </div>
                <time>{date(String(item.occurred_at))}</time>
              </li>
            ))}
          </ol>
        ) : (
          "No recorded events"
        )
      ) : (
        <pre>{JSON.stringify(data.value, null, 2)}</pre>
      )}
      <Paging
        next={data?.next_cursor}
        go={(c) => set([...stack, c])}
        back={stack.length ? () => set(stack.slice(0, -1)) : undefined}
      />
    </section>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
