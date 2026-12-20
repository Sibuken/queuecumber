import { test } from "node:test";
import assert from "node:assert/strict";
import { bounds, reconcile } from "../src/time.ts";
test("AC-605 parallel branches and retry", () => {
  assert.deepEqual(
    bounds([
      [0, 2],
      [5, 7],
      [1, 6],
    ]),
    [0, 7],
  );
  assert.deepEqual(
    [8, 9, 10].map((n) => reconcile(8, n)),
    ["ignore", "changed", "reset"],
  );
});
