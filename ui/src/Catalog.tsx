import { useState } from "react";
import { useDebouncedValue } from "@mantine/hooks";
import { Paging, useRead, type Reply } from "./client";
import type { Shape } from "./input";
import { WorkflowDialog, type Workflow, type Draft } from "./WorkflowInput";
import s from "./style.module.css";

function parameters(shape: Shape) {
  if (!shape.properties) {
    if (shape.type === "array")
      return "List of " + (shape.items?.type ?? "JSON") + " values";
    return shape.type === "null" ? "No parameters" : (shape.type ?? "JSON");
  }
  const names = [
    ...new Set([...(shape.required ?? []), ...Object.keys(shape.properties)]),
  ];
  if (!names.length) return "No parameters";
  return (
    names.slice(0, 4).join(", ") +
    (names.length > 4 ? " +" + (names.length - 4) : "")
  );
}

const keyOf = (workflow: Workflow) =>
  JSON.stringify([workflow.workflow, workflow.version]);

export function Catalog({ waiting }: { waiting: boolean }) {
  const [selected, select] = useState<Workflow>();
  const [drafts] = useState(() => new Map<string, Draft>());
  const [stack, set] = useState<string[]>([]);
  const [filter, change] = useState("");
  const [search] = useDebouncedValue(filter.trim(), 180);
  const query = new URLSearchParams({ limit: "50" });
  if (search) query.set("search", search);
  if (stack.length) query.set("cursor", stack.at(-1)!);
  const { data, error } = useRead<Reply<"listWorkflows">>("workflows?" + query);
  return (
    <>
      <div className={s.catalogTools}>
        <input
          type="search"
          aria-label="Search workflows"
          placeholder="Search workflows"
          maxLength={200}
          value={filter}
          onChange={(event) => {
            change(event.target.value);
            set([]);
          }}
        />
        {filter && (
          <button
            className={s.clear}
            onClick={() => {
              change("");
              set([]);
            }}
          >
            Clear
          </button>
        )}
        {data && !data.next_cursor && !stack.length && (
          <span>
            {data.items.length}{" "}
            {data.items.length === 1 ? "workflow" : "workflows"}
          </span>
        )}
      </div>
      <section className={s.catalog} aria-label="Workflows">
        {!data ? (
          <p role={error ? "alert" : undefined}>{error || "Loading…"}</p>
        ) : data.items.length === 0 ? (
          <p>{search ? "No workflows match this search." : "Empty catalog"}</p>
        ) : (
          <>
            <div className={s.catalogLabels} aria-hidden="true">
              <span>Workflow</span>
              <span>Input parameters</span>
              <span>Signals</span>
            </div>
            {data.items.map((w) => {
              const signals = Object.keys(w.signals ?? {}).length;
              return (
                <button
                  key={keyOf(w)}
                  className={s.catalogRow}
                  aria-label={(w.manual_start ? "Run " : "View ") + w.workflow}
                  aria-haspopup="dialog"
                  onClick={() => select(w)}
                >
                  <span className={s.workflowName}>
                    <svg
                      width="32"
                      height="32"
                      viewBox="0 0 24 24"
                      fill="none"
                      stroke="currentColor"
                      strokeWidth="1.7"
                      aria-hidden="true"
                    >
                      <rect x="3" y="9" width="6" height="6" rx="1.5" />
                      <rect x="15" y="3" width="6" height="6" rx="1.5" />
                      <rect x="15" y="15" width="6" height="6" rx="1.5" />
                      <path d="M9 12h3M15 6h-3v12h3" />
                    </svg>
                    <span>{w.workflow}</span>
                    <small>v{w.version}</small>
                  </span>
                  <span className={s.parameters}>
                    {parameters(w.input_schema)}
                  </span>
                  <span className={s.signals}>
                    {signals
                      ? signals + (signals === 1 ? " signal" : " signals")
                      : "—"}
                  </span>
                  <span className={s.launchAction}>
                    {w.manual_start ? "▶  Run" : "View"}
                  </span>
                </button>
              );
            })}
          </>
        )}
      </section>
      <Paging
        next={data?.next_cursor}
        go={(c) => set([...stack, c])}
        back={stack.length ? () => set(stack.slice(0, -1)) : undefined}
      />
      {selected && (
        <WorkflowDialog
          workflow={selected}
          saved={drafts.get(keyOf(selected))}
          waiting={waiting}
          close={(draft) => {
            drafts.set(keyOf(selected), draft);
            select(undefined);
          }}
        />
      )}
    </>
  );
}
