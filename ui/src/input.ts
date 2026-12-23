// The subset emitted by queuecumber._runtime.catalog.schema.
export type Shape = {
  type?: string;
  properties?: Record<string, Shape>;
  required?: string[];
  additionalProperties?: boolean;
  items?: Shape;
};

export function initial(shape: Shape): unknown {
  if (shape.properties)
    return Object.fromEntries(
      (shape.required ?? []).map((key) => [
        key,
        initial(shape.properties![key]),
      ]),
    );
  if (shape.type === "array") return [];
  if (shape.type === "object") return {};
  if (shape.type === "null") return null;
  return undefined;
}

export function parseInput(text: string): unknown {
  try {
    return JSON.parse(text, (_, value) => {
      if (
        typeof value === "number" &&
        !(Math.abs(value) <= Number.MAX_SAFE_INTEGER)
      )
        throw new RangeError("Number outside the safe range");
      return value;
    });
  } catch (error) {
    if (error instanceof RangeError) throw error;
    throw Error("Invalid JSON. Check quotes, commas and brackets.");
  }
}

// Free-form dictionaries have no named fields and can be mid-edit.
export class JsonDraft {
  text: string;
  constructor(text: string) {
    this.text = text;
  }
}

export function validateInput(
  shape: Shape,
  value: unknown,
  path = "Input",
  partial = false,
): unknown {
  if (value instanceof JsonDraft) {
    try {
      value = parseInput(value.text);
    } catch (error) {
      throw Error(path + " — " + (error as Error).message);
    }
  }
  if (value === undefined) {
    if (partial) return undefined;
    throw Error(path + " is required.");
  }
  switch (shape.type) {
    case "object": {
      if (!value || typeof value !== "object" || Array.isArray(value)) break;
      const fields = shape.properties;
      if (!fields) return value;
      if (!partial)
        for (const key of shape.required ?? [])
          if (!Object.hasOwn(value, key))
            throw Error(path + "." + key + " is required.");
      return Object.fromEntries(
        Object.entries(value).map(([key, item]) => {
          const name = path + "." + key;
          if (!Object.hasOwn(fields, key))
            throw Error(name + " is not a workflow parameter.");
          return [key, validateInput(fields[key], item, name, partial)];
        }),
      );
    }
    case "array":
      if (!Array.isArray(value)) break;
      return value.map((item, i) => {
        const name = path + "[" + i + "]";
        if (item === undefined)
          throw Error(name + " needs a value or must be removed.");
        return validateInput(shape.items ?? {}, item, name, partial);
      });
    case "null":
      if (value === null) return null;
      break;
    case "integer":
      if (Number.isSafeInteger(value)) return value;
      break;
    case "number":
      if (
        typeof value !== "number" ||
        !(Math.abs(value) <= Number.MAX_SAFE_INTEGER)
      )
        break;
      if (!Number.isInteger(value)) return value;
      // The Rust validator distinguishes JSON 1.0 (float) from 1 (integer).
      const raw = (JSON as JSON & { rawJSON?: (s: string) => unknown }).rawJSON;
      if (!raw)
        throw Error("Update your browser to send whole-valued decimals.");
      return raw(String(value) + ".0");
    case "boolean":
    case "string":
      if (typeof value === shape.type) return value;
      break;
    default:
      return value;
  }
  throw Error(path + " must have type " + shape.type + ".");
}
