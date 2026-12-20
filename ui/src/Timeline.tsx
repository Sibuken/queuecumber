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
  QUEUED: ["#9caec0", "◷ Очередь"],
  RUNNING: ["#169987", "▶ Работа"],
  RETRY_WAIT: ["#de9539", "↻ Повтор"],
  TIMER: ["#7472de", "◴ Таймер"],
  SIGNAL: ["#389cd7", "⚑ Сигнал"],
  LIMIT: ["#c578ae", "⊘ Лимит"],
  CHILD: ["#4b75cf", "↳ Ребёнок"],
  REVIEW: ["#dc5260", "! Сверка"],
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
          formatter: (n: number) => n / 1000 + " с",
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
        aria-label="Временная ось"
        ref={ref}
        width={920 * zoom}
        height={Math.max(150, nodes.length * 36 + 55)}
      />
    </div>
  );
}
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
      <button ref={back} onClick={close}>
        Закрыть попытку
      </button>
      <h2>Попытка · {v.outcome}</h2>
      <code>{v.attempt_id}</code>
      <p>
        {date(v.start_at)} → {v.end_at ? date(v.end_at) : "в работе"} ·{" "}
        {v.build_id} · {v.worker_session_id} {v.error_code}
      </p>
      <code>trace · {v.trace_id || "—"}</code>
      {[v.trace_url, v.logs_url].map(
        (link, i) =>
          link &&
          /^https:\/\//.test(link) && (
            <a key={i} href={link} rel="noreferrer" target="_blank">
              {i ? "Поиск логов" : "Трасса"}
            </a>
          ),
      )}
      <h3>Логи</h3>
      {!allowed ? (
        "Нет доступа к логам"
      ) : !data ? (
        error || "Загрузка…"
      ) : (
        <>
          {data.incomplete && (
            <p role="alert">
              Есть пропуски · последний пакет {date(data.last_batch_at)}
            </p>
          )}
          {!data.items.length
            ? "Логи недоступны или удалены"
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
    [selected, select] = useState<Interval>(),
    [range, filter] = useState("");
  const focus = useRef<HTMLButtonElement | null>(null);
  const { data, error } = useRead<Reply<"getGraph">>(
    "runs/" +
      run.run_id +
      "/graph?limit=20" +
      range +
      (stack.length ? "&cursor=" + stack.at(-1) : ""),
  );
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
  if (!data) return <section>{error || "Загрузка…"}</section>;
  const nodes = data.nodes.slice(0, 20);
  if (
    nodes.some((n) => n.intervals.length > 1000 || n.predecessors.length > 200)
  )
    return <section>Превышен размер графа</section>;
  return (
    <>
      <section>
        <div className={s.row}>
          <h2>Временная ось</h2>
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
            aria-label="Уменьшить"
            onClick={() => scale(Math.max(1, zoom - 1))}
          >
            −
          </button>
          {zoom}×
          <button
            aria-label="Увеличить"
            onClick={() => scale(Math.min(4, zoom + 1))}
          >
            +
          </button>
          <details>
            <summary>Диапазон</summary>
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
              <input aria-label="Начало" type="datetime-local" name="since" />
              <input aria-label="Конец" type="datetime-local" name="until" />
              <button>Применить</button>
            </form>
          </details>
        </div>
        {!nodes.length ? (
          "Нет записанных шагов"
        ) : (
          <>
            <Chart nodes={nodes} now={now} zoom={zoom} select={select} />
            {nodes.map((n) => {
              let num = 0;
              return (
                <div key={n.step_id} className={s.entry}>
                  <strong>{n.step_id}</strong>　<span>{n.label}</span>
                  {n.child_run_id && (
                    <button onClick={() => nav.open(n.child_run_id!)}>
                      К ребёнку
                    </button>
                  )}
                  <div className={s.row}>
                    {n.intervals.map((v, i) =>
                      v.attempt_id ? (
                        <button
                          aria-label={n.step_id + " · попытка " + ++num}
                          key={v.attempt_id}
                          onClick={(e) => {
                            focus.current = e.currentTarget;
                            select(v);
                          }}
                        >
                          ▶ Попытка {num} ·{" "}
                          {duration(
                            (v.end_at ? Date.parse(v.end_at) : now) -
                              Date.parse(v.start_at),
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
