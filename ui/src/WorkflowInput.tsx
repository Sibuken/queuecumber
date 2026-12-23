import { useLayoutEffect, useRef, useState } from "react";
import {
  initial,
  JsonDraft,
  parseInput,
  validateInput,
  type Shape,
} from "./input";
import s from "./style.module.css";
import { useNav, type Reply } from "./client";

export type Workflow = Reply<"listWorkflows">["items"][number];
export type Draft = { value: unknown; text: string | null };

type FieldProps = {
  shape: Shape;
  name: string;
  value: unknown;
  change: (value: unknown) => void;
};

function Field({ shape, name, value, change }: FieldProps) {
  const fields = shape.properties;
  if (fields) {
    const data = (value ?? {}) as Record<string, unknown>;
    // JSON object keys may be reordered in storage. The required array keeps
    // declaration order. Put full-width groups after the compact fields.
    const keys = new Set([...(shape.required ?? []), ...Object.keys(fields)]);
    const group = (key: string) =>
      Number(fields[key].type === "array" || !!fields[key].properties);
    const children = [...keys]
      .sort((a, b) => group(a) - group(b))
      .map((key) => {
        const field = fields[key];
        const required = shape.required?.includes(key);
        const included = Object.hasOwn(data, key);
        const update = (item: unknown) => change({ ...data, [key]: item });
        if (!required && !included)
          return (
            <button
              type="button"
              className={s.optional}
              key={key}
              onClick={() => update(initial(field))}
            >
              + Add {key} <small>Optional · {field.type}</small>
            </button>
          );
        return (
          <div key={key} className={s.inputField}>
            <Field
              shape={field}
              name={key}
              value={included ? data[key] : undefined}
              change={update}
            />
            {!required && (
              <button
                type="button"
                aria-label={"Use default for " + key}
                onClick={() => {
                  const next = { ...data };
                  delete next[key];
                  change(next);
                }}
              >
                Use default
              </button>
            )}
          </div>
        );
      });
    const grid = (
      <div className={s.fieldGrid}>
        {children.length ? children : <span>No parameters</span>}
      </div>
    );
    return name ? (
      <fieldset>
        <legend>{name}</legend>
        {grid}
      </fieldset>
    ) : (
      grid
    );
  }
  const label = name || "Value";
  if (shape.type === "array") {
    const items = (value ?? []) as unknown[];
    const item = shape.items ?? {};
    return (
      <fieldset>
        <legend>
          {label} <small>List · {items.length}</small>
        </legend>
        {items.map((entry, index) => (
          <div className={s.inputField} key={index}>
            <Field
              shape={item}
              name={"Item " + (index + 1)}
              value={entry}
              change={(v) =>
                change(items.map((item, i) => (i === index ? v : item)))
              }
            />
            <button
              type="button"
              aria-label={"Remove " + label + " " + (index + 1)}
              onClick={() => change(items.filter((_, i) => index !== i))}
            >
              Remove
            </button>
          </div>
        ))}
        <button type="button" onClick={() => change([...items, initial(item)])}>
          + Add item
        </button>
      </fieldset>
    );
  }
  const numeric = shape.type === "integer" || shape.type === "number";
  return (
    <label>
      <span>
        {label} <small>{shape.type ?? "JSON"}</small>
      </span>
      {shape.type === "boolean" ? (
        <select
          aria-label={label}
          value={String(value ?? "")}
          onChange={(e) =>
            change(
              e.target.value === "" ? undefined : e.target.value === "true",
            )
          }
        >
          <option value="">Choose…</option>
          <option value="true">True</option>
          <option value="false">False</option>
        </select>
      ) : shape.type === "null" ? (
        <input aria-label={label} readOnly value="null" />
      ) : numeric ? (
        <input
          aria-label={label}
          type="number"
          step={shape.type === "integer" ? "1" : "any"}
          value={typeof value === "number" ? value : ""}
          onChange={(e) =>
            change(e.target.value === "" ? undefined : e.target.valueAsNumber)
          }
        />
      ) : shape.type === "string" ? (
        <textarea
          aria-label={label}
          rows={1}
          value={String(value ?? "")}
          onChange={(e) => change(e.target.value)}
        />
      ) : (
        <textarea
          aria-label={label}
          className={s.jsonInput}
          rows={4}
          spellCheck={false}
          value={
            value instanceof JsonDraft
              ? value.text
              : JSON.stringify(value ?? {}, null, 2)
          }
          onChange={(e) => change(new JsonDraft(e.target.value))}
        />
      )}
    </label>
  );
}

export function useParameters(shape: Shape, saved?: Draft) {
  const [draft, setDraft] = useState(() =>
    saved ? saved.value : initial(shape),
  );
  const [text, setText] = useState<string | null>(saved?.text ?? null);
  const [error, setError] = useState("");
  const raw = text !== null;

  function apply(action: "Form" | "JSON") {
    try {
      if (action === "Form" && text === "" && draft === undefined) {
        setText(null);
        setError("");
        return;
      }
      const value = raw ? parseInput(text) : draft;
      const input = validateInput(shape, value, "Input", true);
      if (action === "JSON") {
        setText(JSON.stringify(input, null, 2) ?? "");
      } else {
        setDraft(value);
        setText(null);
      }
      setError("");
    } catch (e) {
      setError((e as Error).message);
    }
  }

  const editor = (
    <>
      <div className={s.inputHeading}>
        <strong>Parameters</strong>
        <div className={s.switch} role="group" aria-label="Input mode">
          {(["Form", "JSON"] as const).map((mode) => (
            <button
              type="button"
              key={mode}
              aria-pressed={raw === (mode === "JSON")}
              onClick={() => {
                if (raw !== (mode === "JSON")) apply(mode);
              }}
            >
              {mode}
            </button>
          ))}
        </div>
      </div>
      {raw ? (
        <textarea
          className={s.jsonInput}
          rows={7}
          aria-label="Workflow input JSON"
          spellCheck={false}
          autoCapitalize="off"
          autoComplete="off"
          value={text}
          onChange={(e) => {
            setError("");
            setText(e.target.value);
          }}
        />
      ) : (
        <Field
          shape={shape}
          name=""
          value={draft}
          change={(v) => {
            setError("");
            setDraft(v);
          }}
        />
      )}
      {error && (
        <div role="alert">
          {error}
          {raw && (
            <button
              type="button"
              onClick={() => {
                setText(null);
                setError("");
              }}
            >
              Discard JSON edits
            </button>
          )}
        </div>
      )}
    </>
  );
  const format = raw && (
    <button type="button" onClick={() => apply("JSON")}>
      Format JSON
    </button>
  );
  function submit(callback: (value: unknown) => void) {
    try {
      const input = validateInput(shape, raw ? parseInput(text) : draft);
      setError("");
      callback(input);
    } catch (error) {
      setError((error as Error).message);
    }
  }
  function reset(next: Shape, saved?: Draft) {
    setDraft(saved ? saved.value : initial(next));
    setText(saved?.text ?? null);
    setError("");
  }
  return {
    editor,
    format,
    submit,
    reset,
    setError,
    draft: { value: draft, text },
  };
}

export function WorkflowDialog({
  workflow,
  saved,
  close,
  waiting,
}: {
  workflow: Workflow;
  saved?: Draft;
  close: (draft: Draft) => void;
  waiting: boolean;
}) {
  const nav = useNav();
  const shape: Shape = workflow.input_schema;
  const disabled = !workflow.manual_start || nav.stale || waiting;
  const parameters = useParameters(shape, saved);
  const dialog = useRef<HTMLDialogElement>(null);
  useLayoutEffect(() => {
    const element = dialog.current!;
    element.showModal();
    return () => element.close();
  }, []);
  const dismiss = () => close(parameters.draft);
  return (
    <dialog
      className={s.workflowDialog}
      aria-labelledby="workflow-title"
      ref={dialog}
      onCancel={(event) => {
        event.preventDefault();
        if (!waiting) dismiss();
      }}
    >
      <div className={s.dialogHeading}>
        <div>
          <small>
            {workflow.manual_start ? "Run workflow" : "Workflow details"} ·{" "}
            {nav.scope.cluster} / {nav.scope.namespace} / {nav.scope.tenant}
          </small>
          <h2 id="workflow-title">
            {workflow.workflow} <span>v{workflow.version}</span>
          </h2>
        </div>
        <button
          aria-label="Close workflow"
          disabled={waiting}
          onClick={dismiss}
        >
          ×
        </button>
      </div>
      {!workflow.manual_start && (
        <p>Manual start is unavailable for this workflow or your role.</p>
      )}
      {nav.stale && <p role="alert">Offline · actions disabled</p>}
      <form
        className={s.launch}
        onSubmit={(e) => {
          e.preventDefault();
          parameters.submit((input) => {
            if (!disabled)
              nav.ask({
                title: "Start workflow",
                path: "runs",
                target: workflow.workflow,
                effect: "New request in project " + nav.scope.tenant,
                body: {
                  workflow: workflow.workflow,
                  version: workflow.version,
                  input,
                },
                onSuccess: dismiss,
                onReject: parameters.setError,
              });
          });
        }}
      >
        {parameters.editor}
        <div className={s.inputActions}>
          {parameters.format}
          <button type="button" disabled={waiting} onClick={dismiss}>
            {workflow.manual_start ? "Cancel" : "Close"}
          </button>
          {workflow.manual_start && (
            <button className={s.primary} disabled={disabled}>
              {waiting ? "Starting…" : "Start"}
            </button>
          )}
        </div>
      </form>
    </dialog>
  );
}
