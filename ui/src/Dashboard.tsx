import { useEffect, useMemo, useState } from "react";
import { ApiError, request, url, type Reply, type Scope } from "./client";
import { date } from "./time";
import s from "./style.module.css";

type Capacity = Reply<"getCapacity">;
type Pool = Capacity["items"][number];
type Counts = Reply<"getAttention">;

function useSamples<T>(endpoint: string, delay: number, limit: number) {
  const [values, set] = useState<T[]>([]);
  const [error, fail] = useState("");
  useEffect(() => {
    if (!endpoint) return;
    let timer: number;
    let active: AbortController | undefined;
    async function read() {
      clearTimeout(timer);
      active?.abort();
      if (document.hidden) return;
      const req = (active = new AbortController());
      try {
        const value = await request<T>(endpoint, { signal: req.signal });
        if (!req.signal.aborted) {
          set((old) => [...old, value].slice(-limit));
          fail("");
        }
      } catch (e) {
        if (!req.signal.aborted)
          fail(e instanceof ApiError ? e.message : "Disconnected");
      } finally {
        if (!req.signal.aborted) timer = window.setTimeout(read, delay);
      }
    }
    void read();
    document.addEventListener("visibilitychange", read);
    return () => {
      clearTimeout(timer);
      active?.abort();
      document.removeEventListener("visibilitychange", read);
    };
  }, [endpoint, delay, limit]);
  return { values, error };
}

export function useDashboard(
  scope: Scope,
  attention: boolean,
  capacity: boolean,
) {
  const counts = useSamples<Counts>(
    attention ? url(scope, "attention") : "",
    60000,
    1,
  );
  const pools = useSamples<Capacity>(
    capacity ? url(scope, "capacity", true) : "",
    15000,
    61,
  );
  return { counts: counts.error ? undefined : counts.values.at(-1), pools };
}

const poolKey = (pool: Pool) => JSON.stringify([pool.queue, pool.pool]);
function samples(values: Capacity[]) {
  const end = Date.parse(values.at(-1)?.as_of ?? "");
  return values
    .map((value) => ({
      time: Date.parse(value.as_of),
      pools: new Map(value.items.map((row) => [poolKey(row), row])),
    }))
    .filter((sample) => end - sample.time <= 900000);
}

function Trend({
  values,
  pool,
  field,
}: {
  values: ReturnType<typeof samples>;
  pool: Pool;
  field: "pending" | "age_seconds";
}) {
  const end = values.at(-1)!.time;
  const key = poolKey(pool);
  const points = values.map(({ time, pools }) => ({
    time,
    value: pools.get(key)?.[field],
  }));
  const peak = Math.max(0, ...points.map((p) => p.value ?? 0));
  const high = Math.max(1, peak);
  const path = points
    .map(({ value, time }, i) => {
      if (value === undefined) return "";
      const previous = points[i - 1];
      const join =
        previous?.value !== undefined && time - previous.time < 35000;
      return (
        (join ? "L" : "M") +
        (150 - (end - time) / 6000) +
        " " +
        (34 - (30 * value) / high)
      );
    })
    .join(" ");
  const label =
    field === "pending" ? "Pending commands" : "Oldest eligible command";
  const unit = field === "pending" ? "" : " s";
  return (
    <div className={s.trend}>
      <span>{label}</span>
      <strong>
        {pool[field]}
        {unit}
        <small>
          {points.some((p) => p.time < end && p.value !== undefined)
            ? "Peak " + peak + unit
            : "First sample"}
        </small>
      </strong>
      <svg
        viewBox="0 0 154 38"
        role="img"
        aria-label={label + " over the last 15 minutes"}
      >
        <path d="M0 34H150" stroke="var(--line)" />
        <path d={path} fill="none" stroke="currentColor" strokeWidth="2" />
        <circle
          cx="150"
          cy={34 - (30 * pool[field]) / high}
          r="3"
          fill="currentColor"
        />
      </svg>
      <small>15 min ago</small>
      <small>Now</small>
    </div>
  );
}

export function CapacityView({
  values,
  error,
}: {
  values: Capacity[];
  error: string;
}) {
  const history = useMemo(() => samples(values), [values]);
  const sample = values.at(-1);
  if (error) return <p role="alert">{error}</p>;
  if (!sample) return <section>Loading…</section>;
  return (
    <>
      <p className={s.sampleTime}>
        Sampled {date(sample.as_of)} · Every 15 seconds while this page is
        visible. Gaps indicate missing samples.
      </p>
      {!sample.items.length && <section>No pools or waiting commands.</section>}
      <div className={s.poolGrid}>
        {sample.items.map((pool) => (
          <section key={poolKey(pool)}>
            <small>Queue · {pool.queue}</small>
            <h2>{pool.pool}</h2>
            <div className={s.poolSlots}>
              <span>
                <b>{pool.busy}</b> busy
              </span>
              <span>
                <b>{pool.free}</b> free
              </span>
              {pool.busy + pool.free > 0 ? (
                <progress
                  aria-label="Busy slots"
                  value={pool.busy}
                  max={pool.busy + pool.free}
                />
              ) : (
                <span>No serving slots</span>
              )}
            </div>
            <div className={s.trends}>
              <Trend field="pending" pool={pool} values={history} />
              <Trend field="age_seconds" pool={pool} values={history} />
            </div>
          </section>
        ))}
      </div>
    </>
  );
}
