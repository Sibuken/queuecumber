import { test } from "node:test";
import assert from "node:assert/strict";
import {
  initial,
  parseInput,
  validateInput,
  type Shape,
} from "../src/input.ts";

const shipment: Shape = {
  type: "object",
  additionalProperties: false,
  required: ["items", "insured"],
  properties: {
    items: {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        required: ["units"],
        properties: { units: { type: "integer" }, weight: { type: "number" } },
      },
    },
    insured: { type: "boolean" },
    note: { type: "string" },
  },
};

test("AC-606 typed data round trips and keeps omitted defaults", () => {
  const text = '{"items":[{"units":0,"weight":1.0}],"insured":false}';
  const value = parseInput(text);
  assert.equal(JSON.stringify(validateInput(shipment, value)), text);
  assert.deepEqual(initial(shipment), { items: [], insured: undefined });
  assert.equal(validateInput({ type: "null" }, null), null);
  assert.equal(validateInput({ type: "string" }, ""), "");
  assert.deepEqual(validateInput({ type: "object" }, { free: [1, "str"] }), {
    free: [1, "str"],
  });
});

test("AC-606 field errors identify the item and protect the launch payload", () => {
  const check = (text: string) => validateInput(shipment, parseInput(text));
  assert.throws(() => check('{"items":'), /JSON/);
  assert.throws(() => check('{"items":[] }'), /insured/);
  assert.throws(() => check('{"items":[],"insured":"false"}'), /insured/);
  assert.throws(
    () => check('{"items":[{"units":1.1}],"insured":true}'),
    /items\[0\]\.units/,
  );
  assert.throws(
    () => check('{"items":[{}],"insured":true}'),
    /items\[0\]\.units/,
  );
  assert.throws(
    () => check('{"items":[],"insured":true,"__proto__":{}}'),
    /__proto__/,
  );
  assert.throws(() => parseInput('{"key":9007199254740993}'), /number/i);
  assert.throws(() => parseInput("1e400"), /number/i);
  assert.throws(
    () => validateInput({ type: "array", items: { type: "string" } }, {}),
    /array/,
  );
});
