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
export type Session = Reply<"sessionStatus">;
export type Intent = {
  path: string;
  title: string;
  target: string;
  body: Record<string, unknown>;
  effect: string;
  infra?: boolean;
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
    throw Error("Недопустимый ответ");
  if (x && typeof x === "object") {
    const entries = Object.entries(x);
    if (entries.length > 5000) throw Error("Слишком много объектов");
    for (const [k, v] of entries) {
      if (k.length > 1024) throw Error("Недопустимое поле");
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
          400: "Проверьте параметры",
          401: "Требуется вход",
          403: "Нет доступа",
          404: "Объект не найден",
          409: "Конфликт. Проверьте актуальные данные",
          410: "История удалена",
          422: "Проверьте значения полей",
          503: "Кластер недоступен",
        } as Record<number, string>
      )[status] || "Ошибка сервера",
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
export function useRead<T>(path: string, infra = false) {
  const nav = useNav();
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
            error: e instanceof ApiError ? e.message : "Связь прервана",
          });
      });
    return () => c.abort();
  }, [endpoint, nav.revision]);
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
      {back && <button onClick={back}>← Назад</button>}
      {next && <button onClick={() => go(next)}>Далее →</button>}
    </footer>
  ) : null;
}
export const segment = encodeURIComponent;
