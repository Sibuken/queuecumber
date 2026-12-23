import { changeLocation, useLocation, validId } from "./navigation";
import { useEffect, useRef, useState } from "react";
import { init, use } from "echarts/core";
import { CustomChart, type CustomSeriesOption } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import type { components } from "./api";
import { useRead, useNav, Paging, type Reply, type Run } from "./client";
import { bounds, date, duration } from "./time";
import s from "./style.module.css";
use([CustomChart, GridComponent, TooltipComponent, CanvasRenderer]);
type Interval = components["schemas"]["Interval"];
type Node = Reply<"getGraph">["nodes"][number];
const legend: Record<Interval["kind"], [string, string]> = {
  QUEUED: ["#9caec0", "◷ Queue"],
  RUNNING: ["#169987", "▶ Running"],
  RETRY_WAIT: ["#de9539", "↻ Retry"],
  TIMER: ["#7472de", "◴ Timer"],
  SIGNAL: ["#389cd7", "⚑ Signal"],
  LIMIT: ["#c578ae", "⊘ Limit"],
  CHILD: ["#4b75cf", "↳ Child"],
  REVIEW: ["#dc5260", "! Review"],
};
function Chart({
  nodes,
  now,
  zoom,
  select,
}: {
  nodes: Node[];
  now: number;
  zoom: number;
  select: (v: Interval) => void;
}) {
  const ref = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const canvas = ref.current!;
    const rows = nodes
      .flatMap((node, i) =>
        node.intervals.map((v) => ({
          v,
          node,
          i,
          a: Date.parse(v.start_at),
          b: v.end_at ? Date.parse(v.end_at) : now,
        })),
      )
      .filter(
        (r) =>
          Number.isFinite(r.a) &&
          Number.isFinite(r.b) &&
          r.a <= r.b &&
          legend[r.v.kind],
      );
    if (!rows.length) return;
    const [lo, hi] = bounds(rows.map((v) => [v.a, v.b]));
    const chart = init(canvas, null, {
      renderer: "canvas",
      devicePixelRatio: 1,
      width: canvas.width,
      height: canvas.height,
    });
    const series: CustomSeriesOption = {
      type: "custom",
      encode: { x: [0, 1], y: 2 },
      data: rows.map((r) => [r.a - lo, r.b - lo, r.i]),
      renderItem: (params, api) => {
        const r = rows[params.dataIndex];
        const [x, y] = api.coord([r.a - lo, r.i]),
          end = api.coord([r.b - lo, r.i])[0];
        const links = r.node.predecessors.flatMap((p) => {
          const pred = rows
            .filter((t) => t.node.step_id === p)
            .sort((a, b) => b.b - a.b)[0];
          if (
            !pred ||
            pred.b > r.a ||
            rows.some((t) => t.node === r.node && t.a < r.a)
          )
            return [];
          const [sx, sy] = api.coord([pred.b - lo, pred.i]);
          return [
            {
              type: "polyline" as const,
              shape: {
                points: [
                  [sx, sy],
                  [sx, y],
                  [x, y],
                  [x - 5, y - 4],
                  [x, y],
                  [x - 5, y + 4],
                ],
              },
              style: { stroke: "#8897aa", fill: "none" },
            },
          ];
        });
        return {
          type: "group",
          children: [
            ...links,
            {
              type: "rect",
              shape: {
                x,
                y: y - 9,
                width: Math.max(3, end - x),
                height: 18,
                r: 4,
              },
              style: { fill: legend[r.v.kind][0] },
            },
          ],
        };
      },
    };
    chart.setOption({
      animation: false,
      grid: { left: 110, right: 35, top: 15, bottom: 34 },
      tooltip: {
        renderMode: "richText",
        formatter: (p: { dataIndex: number }) => {
          const r = rows[p.dataIndex];
          return legend[r.v.kind][1] + " · " + duration(r.b - r.a);
        },
      },
      xAxis: {
        type: "value",
        min: 0,
        max: Math.max(hi - lo, 1),
        axisLabel: {
          color: "#8796ab",
          formatter: (n: number) => n / 1000 + " s",
        },
        splitLine: { lineStyle: { color: "#8897aa38" } },
      },
      yAxis: {
        type: "category",
        inverse: true,
        data: nodes.map((n) => n.step_id.slice(0, 14)),
        axisLabel: { color: "#8796ab" },
        axisTick: { show: false },
        axisLine: { show: false },
      },
      series: [series],
    });
    chart.on("click", (e) => {
      const r = rows[e.dataIndex];
      if (r?.v.attempt_id) select(r.v);
    });
    return () => chart.dispose();
  }, [nodes, now, zoom, select]);
  return (
    <div className={s.scroll}>
      <canvas
        aria-label="Timeline"
        ref={ref}
        width={920 * zoom}
        height={Math.max(150, nodes.length * 36 + 55)}
      />
    </div>
  );
}
const emptyLogText: Record<
  NonNullable<Reply<"getAttemptLogs">["availability"]>,
  string
> = {
  available: "No log entries",
  partial: "Logs partially available",
  disabled: "Log storage disabled",
  expired: "Logs expired",
  evicted: "Logs evicted due to storage limits",
  unavailable: "Logs unavailable",
};

function Attempt({
  v,
  id,
  close,
}: {
  v: Interval;
  id: string;
  close: () => void;
}) {
  const nav = useNav(),
    allowed = nav.rights.includes("logs.read");
  const [stack, set] = useState<string[]>([]);
  const { data, error } = useRead<Reply<"getAttemptLogs">>(
    allowed
      ? "runs/" +
          id +
          "/attempts/" +
          v.attempt_id +
          "/logs?limit=100" +
          (stack.length ? "&cursor=" + stack.at(-1) : "")
      : "",
  );
  const back = useRef<HTMLButtonElement>(null);
  useEffect(() => back.current?.focus(), []);
  return (
    <section data-testid="attempt">
      <div className={s.runHeading}>
        <h2>Attempt{v.outcome && " · " + v.outcome}</h2>
        <button ref={back} onClick={close}>
          Close attempt
        </button>
      </div>
      <code>{v.attempt_id}</code>
      {v.error_code && <p className={s.problem}>Error · {v.error_code}</p>}
      <dl className={s.metadata}>
        <div>
          <dt>Started</dt>
          <dd>{date(v.start_at)}</dd>
        </div>
        <div>
          <dt>Finished</dt>
          <dd>{v.end_at ? date(v.end_at) : "Running"}</dd>
        </div>
        <div>
          <dt>Build</dt>
          <dd>{v.build_id || "—"}</dd>
        </div>
        <div>
          <dt>Worker session</dt>
          <dd>
            <code>{v.worker_session_id || "—"}</code>
          </dd>
        </div>
      </dl>
      <code>trace · {v.trace_id || "—"}</code>
      {[v.trace_url, v.logs_url].map(
        (link, i) =>
          link &&
          /^https:\/\//.test(link) && (
            <a key={i} href={link} rel="noreferrer" target="_blank">
              {i ? "Search logs" : "Trace"}
            </a>
          ),
      )}
      <h3>Logs</h3>
      {!allowed ? (
        "No access to logs"
      ) : !data ? (
        error || "Loading…"
      ) : (
        <>
          {data.incomplete && data.items.length > 0 && (
            <p role="alert">
              Logs partially available
              {data.last_batch_at && (
                <> · last batch {date(data.last_batch_at)}</>
              )}
            </p>
          )}
          {!data.items.length
            ? emptyLogText[data.availability ?? "unavailable"]
            : data.items.map((e) => (
                <pre key={e.entry_id}>
                  {date(e.timestamp)} {e.level} {e.message}
                </pre>
              ))}
          <Paging
            next={data.next_cursor}
            go={(c) => set([...stack, c])}
            back={stack.length ? () => set(stack.slice(0, -1)) : undefined}
          />
        </>
      )}
    </section>
  );
}
export default function Timeline({ run }: { run: Run }) {
  const nav = useNav();
  const [stack, page] = useState<string[]>([]),
    [zoom, scale] = useState(1),
    [range, filter] = useState("");
  const focus = useRef<HTMLButtonElement | null>(null);
  const { data, error } = useRead<Reply<"getGraph">>(
    "runs/" +
      run.run_id +
      "/graph?limit=20" +
      range +
      (stack.length ? "&cursor=" + stack.at(-1) : ""),
  );
  const attempt = validId(useLocation().get("attempt"));
  const find = (nodes: Node[] | undefined) =>
    nodes
      ?.flatMap((n) => n.intervals)
      .find((v) => v.attempt_id === attempt && attempt);
  const here = find(data?.nodes);
  const extra = useRead<Reply<"getGraph">>(
    data && attempt && !here
      ? "runs/" + run.run_id + "/graph?attempt_id=" + attempt
      : "",
  );
  const selected = here ?? find(extra.data?.nodes);
  function select(v?: Interval) {
    changeLocation(nav.scope, { attempt: v?.attempt_id });
  }
  const [now, set] = useState(0);
  useEffect(() => {
    if (!data) return;
    const initial = Date.parse(data.as_of),
      clock = performance.now();
    set(initial);
    if (!run.closed_at) {
      const timer = setInterval(() => {
        if (!document.hidden) set(initial + performance.now() - clock);
      }, 1000);
      return () => clearInterval(timer);
    }
  }, [data, run.closed_at]);
  if (!data) return <section>{error || "Loading…"}</section>;
  const nodes = data.nodes.slice(0, 20);
  if (
    nodes.some((n) => n.intervals.length > 1000 || n.predecessors.length > 200)
  )
    return <section>Graph too large</section>;
  return (
    <>
      <section>
        <div className={s.row}>
          <h2>Timeline</h2>
          {run.started_at && (
            <strong>
              {duration(
                (run.closed_at ? Date.parse(run.closed_at) : now) -
                  Date.parse(run.started_at),
              )}
            </strong>
          )}
          <span className={s.grow} />
          <button
            aria-label="Zoom out"
            onClick={() => scale(Math.max(1, zoom - 1))}
          >
            −
          </button>
          {zoom}×
          <button
            aria-label="Zoom in"
            onClick={() => scale(Math.min(4, zoom + 1))}
          >
            +
          </button>
          <details>
            <summary>Range</summary>
            <form
              onSubmit={(e) => {
                e.preventDefault();
                const p = new URLSearchParams();
                new FormData(e.currentTarget).forEach((v, k) => {
                  if (v) p.set(k, new Date(String(v)).toISOString());
                });
                page([]);
                filter("&" + p);
              }}
            >
              <input aria-label="Start" type="datetime-local" name="since" />
              <input aria-label="End" type="datetime-local" name="until" />
              <button>Apply</button>
            </form>
          </details>
        </div>
        {!nodes.length ? (
          "No recorded steps"
        ) : (
          <>
            <div className={s.legend} aria-label="Timeline colors">
              {[
                ...new Set(
                  nodes.flatMap((n) => n.intervals.map((v) => v.kind)),
                ),
              ].map((kind) => (
                <span key={kind}>
                  <svg width="12" height="12" aria-hidden="true">
                    <rect
                      width="12"
                      height="12"
                      rx="3"
                      fill={legend[kind][0]}
                    />
                  </svg>
                  {legend[kind][1].slice(2)}
                </span>
              ))}
            </div>
            <Chart nodes={nodes} now={now} zoom={zoom} select={select} />
            {nodes.map((n) => {
              let num = 0;
              return (
                <div key={n.step_id} className={s.entry}>
                  <strong>{n.step_id}</strong>　<span>{n.label}</span>
                  {n.child_run_id && (
                    <button onClick={() => nav.open(n.child_run_id!)}>
                      Go to child
                    </button>
                  )}
                  <div className={s.row}>
                    {n.intervals.map((v, i) =>
                      v.attempt_id ? (
                        <button
                          aria-label={n.step_id + " · attempt " + ++num}
                          aria-description={v.error_code || v.outcome}
                          key={v.attempt_id}
                          onClick={(e) => {
                            focus.current = e.currentTarget;
                            select(v);
                          }}
                        >
                          ▶ Attempt {num} ·{" "}
                          {duration(
                            (v.end_at ? Date.parse(v.end_at) : now) -
                              Date.parse(v.start_at),
                          )}
                          {(v.error_code || v.outcome === "LOST") && (
                            <span className={s.state} data-status="FAILED">
                              {v.error_code || v.outcome}
                            </span>
                          )}
                        </button>
                      ) : (
                        <small key={i}>
                          {legend[v.kind]?.[1]} ·{" "}
                          {duration(
                            (v.end_at ? Date.parse(v.end_at) : now) -
                              Date.parse(v.start_at),
                          )}
                        </small>
                      ),
                    )}
                  </div>
                </div>
              );
            })}
          </>
        )}
        <Paging
          next={data.next_cursor}
          go={(c) => page([...stack, c])}
          back={stack.length ? () => page(stack.slice(0, -1)) : undefined}
        />
      </section>
      {attempt && !selected && (extra.error || extra.data) && (
        <p role="alert">{extra.error || "Attempt not found in this run."}</p>
      )}
      {selected && (
        <Attempt
          v={selected}
          key={selected.attempt_id}
          id={run.run_id}
          close={() => {
            select(undefined);
            focus.current?.focus();
          }}
        />
      )}
    </>
  );
}
