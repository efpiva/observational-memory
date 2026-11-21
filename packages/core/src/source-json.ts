import { types } from "node:util";
import { plainData, text } from "./admission-wire.ts";
import { array } from "./recording-wire.ts";
export const JSON_WIRE_BYTES = 5 * 1024 * 1024;
export type JsonPath = readonly (string | number)[];
export interface JsonInspectRequest { readonly capturedJson: string; readonly objectPaths: readonly JsonPath[]; readonly valuePaths: readonly JsonPath[] }
export const JSON_CODES = ["INVALID_REQUEST", "INVALID_JSON", "AMBIGUOUS_OBJECT", "INVALID_PATH", "CANNOT_FIT", "INCOMPATIBLE_WIRE", "CAPACITY", "NATIVE_FAILURE", "INVALID_REPLY"] as const;
export type JsonCode = typeof JSON_CODES[number];
export type JsonInspectResult = { readonly wireVersion: 1; readonly status: "ok"; readonly values: readonly string[] }
  | { readonly wireVersion: 1; readonly status: "error"; readonly code: JsonCode };
const failure = (code: JsonCode): JsonInspectResult => Object.freeze({ wireVersion: 1, status: "error", code });
export function paths(input: unknown): (string | number)[][] {
  return array(input, 512).map(p => array(p, 16).map(part => {
    if (typeof part === "number" && Number.isInteger(part) && part >= 0 && part <= 0xffffffff) return part;
    if (typeof part === "string" && part.length > 0) return text(part, 1024, false);
    throw new Error("INVALID_REQUEST");
  }));
}
/** Captures own plain inputs synchronously. No arbitrary payload reserialization. */
export async function inspectJson(native: (wire: string) => unknown, input: JsonInspectRequest): Promise<JsonInspectResult> {
  let wire: string; let count: number;
  try {
    const r = plainData(input, ["capturedJson", "objectPaths", "valuePaths"]);
    const capturedJson = text(r.capturedJson, 2 * 1024 * 1024, false);
    const objectPaths = paths(r.objectPaths); const valuePaths = paths(r.valuePaths);
    if (objectPaths.length + valuePaths.length > 512) throw new Error();
    count = valuePaths.length;
    wire = JSON.stringify({ wireVersion: 1, capturedJson, objectPaths, valuePaths });
    if (Buffer.byteLength(wire) > JSON_WIRE_BYTES) throw new Error();
  } catch { return failure("INVALID_REQUEST"); }
  let reply: unknown;
  try { reply = await native(wire); }
  catch (error) {
    if (typeof error === "object" && error !== null && !types.isProxy(error)) {
      const d = Object.getOwnPropertyDescriptor(error, "message");
      if (d && "value" in d && ["CAPACITY", "INVALID_REQUEST", "CANNOT_FIT"].includes(d.value)) return failure(d.value);
    }
    return failure("NATIVE_FAILURE");
  }
  try {
    const parsed: unknown = JSON.parse(text(reply, JSON_WIRE_BYTES, false));
    const r = plainData(parsed, ["wireVersion", "status", "values", "code"], ["values", "code"]);
    if (r.wireVersion !== 1) throw new Error();
    if (r.status === "error") {
      plainData(parsed, ["wireVersion", "status", "code"]);
      if (!JSON_CODES.includes(r.code as JsonCode) || r.code === "INVALID_REPLY") throw new Error();
      return failure(r.code as JsonCode);
    }
    plainData(parsed, ["wireVersion", "status", "values"]);
    if (r.status !== "ok") throw new Error();
    let total = 0;
    const values = array(r.values, 512).map(value => {
      const raw = text(value, 2 * 1024 * 1024, false);
      total += Buffer.byteLength(raw);
      if (total > 2 * 1024 * 1024) throw new Error();
      JSON.parse(raw); // syntax validation only; never use the converted value.
      return raw;
    });
    if (values.length !== count) throw new Error();
    return Object.freeze({ wireVersion: 1, status: "ok", values: Object.freeze(values) });
  } catch { return failure("INVALID_REPLY"); }
}
