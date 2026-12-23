import { useSyncExternalStore } from "react";
import type { Scope } from "./client";

const fields = [
  "cluster",
  "namespace",
  "tenant",
  "page",
  "section",
  "run",
  "tab",
  "attempt",
  "workflow",
  "state",
  "since",
  "until",
  "view",
  "errors",
] as const;
type Change = Partial<Record<(typeof fields)[number], string | undefined>>;
function subscribe(callback: () => void) {
  window.addEventListener("popstate", callback);
  window.addEventListener("hashchange", callback);
  return () => {
    window.removeEventListener("popstate", callback);
    window.removeEventListener("hashchange", callback);
  };
}
export function useLocation() {
  return new URLSearchParams(
    useSyncExternalStore(subscribe, () => location.hash).slice(1),
  );
}

function hashFor(scope: Scope, changes: Change, reset = false) {
  const before = new URLSearchParams(reset ? "" : location.hash.slice(1));
  const next = new URLSearchParams();
  const values: Change = {
    ...changes,
    cluster: scope.cluster,
    namespace: scope.namespace,
    tenant: scope.tenant,
  };
  for (const key of fields) {
    const value = key in values ? values[key] : before.get(key);
    if (value) next.set(key, value);
  }
  return "#" + next;
}
export function shareLink(scope: Scope) {
  return location.origin + location.pathname + hashFor(scope, {});
}

export function changeLocation(scope: Scope, changes: Change, reset = false) {
  const before = new URLSearchParams(location.hash.slice(1));
  const hash = hashFor(scope, changes, reset);
  if (hash === location.hash) return;
  history.replaceState({ ...history.state, scroll: window.scrollY }, "");
  const listChange =
    reset || "page" in changes || "workflow" in changes || "view" in changes;
  history.pushState(
    listChange
      ? {}
      : {
          ...history.state,
          scroll: 0,
          listScroll: before.has("run")
            ? history.state?.listScroll
            : window.scrollY,
        },
    "",
    hash,
  );
  if ("run" in changes || listChange) window.scrollTo(0, 0);
  window.dispatchEvent(new Event("popstate"));
}
export function validId(value: string | null) {
  return value && /^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/i.test(value)
    ? value.toLowerCase()
    : "";
}
export function runFilters(q: URLSearchParams) {
  const filters = new URLSearchParams();
  for (const name of ["workflow", "state", "since", "until"]) {
    const value = q.get(name);
    if (!value || value.length > 256) continue;
    if (
      (name === "since" || name === "until") &&
      !Number.isFinite(Date.parse(value))
    )
      continue;
    filters.set(name, value);
  }
  return filters.toString();
}

// Preserve the initial list view even if the user's defaults change later.
export function pinView(scope: Scope, flat: boolean, errors: boolean) {
  history.replaceState(
    history.state,
    "",
    hashFor(scope, {
      view: flat ? "flat" : "roots",
      errors: errors ? "1" : "0",
    }),
  );
}

export function localTime(value: string | null) {
  if (!value) return "";
  const d = new Date(value);
  return new Date(d.getTime() - d.getTimezoneOffset() * 60000)
    .toISOString()
    .slice(0, 16);
}
