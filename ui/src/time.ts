export function bounds(data: number[][]): [number, number] {
  return data.reduce<[number, number]>(
    ([lo, hi], [a, b]) => [Math.min(lo, a), Math.max(hi, b)],
    [Infinity, -Infinity],
  );
}
export const reconcile = (old: number, n: number) =>
  n <= old ? "ignore" : n === old + 1 ? "changed" : "reset";
export const duration = (ms: number) =>
  (Math.max(0, ms) / 1000).toFixed(2).replace(".", ",") + " с";
export function date(t?: string) {
  return t
    ? new Date(t).toLocaleString("ru-RU", {
        day: "2-digit",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
    : "—";
}
