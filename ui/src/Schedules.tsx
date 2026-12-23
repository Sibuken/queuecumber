import { useLayoutEffect, useRef, useState } from "react";
import { useDebouncedValue } from "@mantine/hooks";
import { List, type Item } from "./actions";
import { useNav, useRead, type Reply } from "./client";
import { useParameters, type Workflow, type Draft } from "./WorkflowInput";
import s from "./style.module.css";

function ScheduleDialog({
  item,
  catalog,
  close,
}: {
  item: Item;
  catalog: Reply<"listWorkflows">;
  close: () => void;
}) {
  const nav = useNav();
  const dialog = useRef<HTMLDialogElement>(null);
  useLayoutEffect(() => {
    const el = dialog.current!;
    el.showModal();
    return () => el.close();
  }, []);
  const [previous, append] = useState<Workflow[]>([]);
  const [cursor, next] = useState("");
  const more = useRead<Reply<"listWorkflows">>(
    cursor ? "workflows?limit=200&cursor=" + encodeURIComponent(cursor) : "",
    false,
    false,
  );
  const page = cursor ? more.data : catalog;
  const workflows = [...previous, ...(page?.items ?? [])];
  const [drafts] = useState(() => new Map<string, Draft>());
  const [name, choose] = useState(
    item.workflow
      ? (catalog.items.find((w) => w.workflow === item.workflow)?.workflow ??
          "")
      : catalog.items[0].workflow,
  );
  const workflow = workflows.find((w) => w.workflow === name);
  const params = useParameters(workflow?.input_schema ?? {});
  const [mode, frequency] = useState(
    item.cron ? "cron" : item.at ? "at" : "interval_ms",
  );
  const [zone, setZone] = useState(String(item.zone ?? "UTC"));
  const [values, set] = useState<Record<string, string>>({
    interval_ms: String(item.interval_ms ?? 3600000),
    cron: String(item.cron ?? "0 10 * * *"),
    at: String(item.at ?? ""),
  });
  const period = values[mode].trim();
  const query =
    period && zone.trim()
      ? new URLSearchParams({ zone: zone.trim(), [mode]: period }).toString()
      : "";
  const [ready] = useDebouncedValue(query, 350);
  const { data, error } = useRead<Reply<"previewSchedule">>(
    ready && ready === query ? "schedule-preview?" + ready : "",
    false,
    false,
  );
  const formatter = () => {
    try {
      return new Intl.DateTimeFormat("en-GB", {
        timeZone: zone.trim(),
        day: "2-digit",
        month: "short",
        year: "numeric",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        timeZoneName: "shortOffset",
      });
    } catch {
      return null;
    }
  };
  const display = formatter();
  const canSubmit = workflow && data && display && !nav.stale;
  const title = item.id ? "Edit schedule" : "Create schedule";
  return (
    <dialog
      ref={dialog}
      className={s.workflowDialog}
      aria-labelledby="schedule-title"
      onCancel={(e) => {
        e.preventDefault();
        close();
      }}
    >
      <div className={s.dialogHeading}>
        <div>
          <small>
            {nav.scope.cluster} / {nav.scope.namespace} / {nav.scope.tenant}
          </small>
          <h2 id="schedule-title">{title}</h2>
        </div>
        <button aria-label="Close schedule" onClick={close}>
          ×
        </button>
      </div>
      <form
        className={s.launch}
        onSubmit={(e) => {
          e.preventDefault();
          if (!canSubmit) return;
          const form = new FormData(e.currentTarget);
          const id = String(form.get("id"));
          params.submit((input) =>
            nav.ask({
              title: "Apply schedule",
              target: id,
              effect:
                "Future runs will use " +
                workflow.workflow +
                " in " +
                zone.trim() +
                ".",
              path: "schedules",
              body: {
                expected_version: item.version ?? 0,
                id,
                workflow: name,
                version: workflow.version,
                input,
                zone: zone.trim(),
                misfire: form.get("misfire"),
                overlap: form.get("overlap"),
                catch_up: Number(form.get("catch_up")),
                [mode]: mode === "interval_ms" ? Number(period) : period,
              },
              onSuccess: close,
              onReject: params.setError,
            }),
          );
        }}
      >
        <div className={s.scheduleFields}>
          <label>
            Schedule ID
            <input
              name="id"
              required
              readOnly={!!item.id}
              defaultValue={String(item.id ?? "")}
            />
          </label>
          <label>
            Workflow
            <select
              value={name}
              onChange={(e) => {
                const w = workflows.find((w) => w.workflow === e.target.value)!;
                if (workflow) drafts.set(name, params.draft);
                choose(w.workflow);
                params.reset(w.input_schema, drafts.get(w.workflow));
              }}
            >
              {!workflow && (
                <option disabled value={name}>
                  Choose a workflow
                </option>
              )}
              {workflows.map((w) => (
                <option key={w.workflow} value={w.workflow}>
                  {w.workflow} · v{w.version}
                </option>
              ))}
            </select>
          </label>
          <label>
            Frequency
            <select value={mode} onChange={(e) => frequency(e.target.value)}>
              <option value="interval_ms">Interval</option>
              <option value="cron">Cron</option>
              <option value="at">Once</option>
            </select>
          </label>
          <label>
            Time zone
            <input
              required
              value={zone}
              onChange={(e) => setZone(e.target.value)}
              placeholder="Europe/Paris"
            />
          </label>
          <label>
            {mode === "at"
              ? "Timestamp with UTC offset"
              : mode === "cron"
                ? "Cron expression"
                : "Interval in milliseconds"}
            <input
              required
              type={mode === "interval_ms" ? "number" : "text"}
              min={1}
              placeholder={mode === "at" ? "2035-09-10T12:00:00Z" : undefined}
              value={values[mode]}
              onChange={(e) => set({ ...values, [mode]: e.target.value })}
            />
          </label>
          <label>
            Missed runs
            <select
              name="misfire"
              defaultValue={String(item.misfire ?? "SKIP")}
            >
              <option>SKIP</option>
              <option>COALESCE</option>
              <option>CATCH_UP</option>
            </select>
          </label>
          <label>
            Catch-up limit
            <input
              name="catch_up"
              type="number"
              required
              min={1}
              max={100}
              defaultValue={Number(item.catch_up ?? 1)}
            />
          </label>
          <label>
            Overlap
            <select
              name="overlap"
              defaultValue={String(item.overlap ?? "LATEST")}
            >
              <option>LATEST</option>
              <option>SKIP</option>
              <option>PARALLEL</option>
            </select>
          </label>
        </div>
        {page?.next_cursor && (
          <button
            type="button"
            onClick={() => {
              append(workflows);
              next(page.next_cursor!);
            }}
          >
            Load more workflows
          </button>
        )}
        {cursor && !page && (
          <p role="status">{more.error || "Loading workflows…"}</p>
        )}
        <div className={s.schedulePreview} aria-live="polite">
          <strong>
            {mode === "at" ? "Scheduled time" : "Next five runs"} · {zone}
          </strong>
          {!query ? (
            <p>Enter a time and zone.</p>
          ) : error || !display ? (
            <p role="alert">
              {error === "Cluster unavailable"
                ? error
                : "Check the time zone and frequency."}
            </p>
          ) : data ? (
            <ol aria-label="Upcoming runs">
              {data.times.map((t) => (
                <li key={t}>
                  <time dateTime={t}>{display.format(new Date(t))}</time>
                </li>
              ))}
            </ol>
          ) : (
            " Calculating…"
          )}
          {mode === "interval_ms" && (
            <small>
              Intervals begin when you save. These times are estimates.
            </small>
          )}
        </div>
        {!!item.id && (
          <label className={s.replaceInput}>
            <input type="checkbox" required />
            Replace the saved input for future runs. Private values are never
            prefilled.
          </label>
        )}
        {workflow ? (
          params.editor
        ) : (
          <p role="alert">
            Select an available workflow.{" "}
            {item.workflow ? "Currently scheduled: " + item.workflow : ""}
          </p>
        )}
        <div className={s.inputActions}>
          {params.format}
          <button type="button" onClick={close}>
            Cancel
          </button>
          <button className={s.primary} disabled={!canSubmit}>
            Review schedule
          </button>
        </div>
      </form>
    </dialog>
  );
}

export function Schedules() {
  const nav = useNav();
  const [item, edit] = useState<Item>();
  const { data, error } = useRead<Reply<"listWorkflows">>(
    item ? "workflows?limit=200" : "",
    false,
    false,
  );
  return (
    <>
      {nav.rights.includes("schedules.write") && (
        <button className={s.primary} onClick={() => edit({})}>
          Create schedule
        </button>
      )}
      {item &&
        (data?.items.length ? (
          <ScheduleDialog
            item={item}
            catalog={data}
            close={() => edit(undefined)}
          />
        ) : (
          <p role="status">
            {error || (data ? "No workflows available." : "Loading workflows…")}{" "}
            <button onClick={() => edit(undefined)}>Cancel</button>
          </p>
        ))}
      <List edit={edit} />
    </>
  );
}
