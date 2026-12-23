import { createContext, useContext, useEffect, useState } from "react";
import type { components, operations } from "./api";
export type Reply<K extends keyof operations> =
  operations[K]["responses"] extends {
    200: { content: { "application/json": infer T } };
  }
    ? T
    : never;
export type Run = components["schemas"]["Run"];
export type Scope = NonNullable<Reply<"sessionStatus">["scopes"]>[number];
export type Session = Reply<"sessionStatus"> & Reply<"login">;
export type Intent = {
  path: string;
  title: string;
  target: string;
  body: Record<string, unknown>;
  effect: string;
  infra?: boolean;
  onSuccess?: () => void;
  onReject?: (message: string) => void;
};
export type Nav = {
  scope: Scope;
  rights: string[];
  infra: string[];
  revision: number;
  open: (id: string) => void;
  ask: (v: Intent) => void;
  stale: boolean;
};
export const Context = createContext<Nav>(null!);
export const useNav = () => useContext(Context);
export function url(scope: Scope, path: string, infra = false) {
  const [p, q] = path.split("?");
  const params = new URLSearchParams(q);
  params.set("namespace", scope.namespace);
  if (!infra) params.set("tenant_id", scope.tenant);
  return (
    "/api/v1/clusters/" +
    encodeURIComponent(scope.cluster) +
    "/" +
    p +
    "?" +
    params
  );
}
function bounded(x: unknown, level = 0): void {
  if (
    level > 32 ||
    (typeof x === "number" &&
      (!Number.isFinite(x) || Math.abs(x) > Number.MAX_SAFE_INTEGER)) ||
    (typeof x === "string" && x.length > 65536)
  )
    throw Error("Invalid response");
  if (x && typeof x === "object") {
    const entries = Object.entries(x);
    if (entries.length > 5000) throw Error("Too many objects");
    for (const [k, v] of entries) {
      if (k.length > 1024) throw Error("Invalid field");
      bounded(v, level + 1);
    }
  }
}
export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
  ) {
    super(
      (
        {
          400: "Check parameters",
          401: "Sign in required",
          403: "Access denied",
          404: "Object not found",
          409: "Conflict. Check current data",
          410: "History deleted",
          422: "Check field values",
          503: "Cluster unavailable",
        } as Record<number, string>
      )[status] || "Server error",
    );
  }
}
export async function request<T>(
  path: string,
  opts: RequestInit = {},
): Promise<T> {
  const res = await fetch(path, {
    ...opts,
    cache: "no-store",
    redirect: "error",
  });
  const data = await res.json();
  if (!res.ok) {
    if (res.status === 401 && !path.endsWith("/session"))
      window.dispatchEvent(new Event("revoked"));
    throw new ApiError(res.status, data.code);
  }
  bounded(data);
  return data;
}
export function useRead<T>(path: string, infra = false, live = true) {
  const nav = useNav();
  const revision = live ? nav.revision : 0;
  const endpoint = path ? url(nav.scope, path, infra) : "";
  const [state, set] = useState<{ key: string; data?: T; error?: string }>({
    key: "",
  });
  useEffect(() => {
    if (!endpoint) return;
    const c = new AbortController();
    request<T>(endpoint, { signal: c.signal })
      .then((data) => {
        if (!c.signal.aborted) set({ key: endpoint, data });
      })
      .catch((e) => {
        if (!c.signal.aborted)
          set({
            key: endpoint,
            error: e instanceof ApiError ? e.message : "Disconnected",
          });
      });
    return () => c.abort();
  }, [endpoint, revision]);
  return state.key === endpoint ? state : { data: undefined, error: undefined };
}
export function Paging({
  next,
  go,
  back,
}: {
  next?: string;
  go: (cursor: string) => void;
  back?: () => void;
}) {
  return next || back ? (
    <footer>
      {back && <button onClick={back}>← Back</button>}
      {next && <button onClick={() => go(next)}>Next →</button>}
    </footer>
  ) : null;
}
export const segment = encodeURIComponent;
