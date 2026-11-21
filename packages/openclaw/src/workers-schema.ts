import { types } from "node:util";
import { plainData } from "@efpiva/observational-memory/admission-wire";
import { array, RECORDING_BYTES } from "@efpiva/observational-memory/recording-wire";

const invalid = (): never => { throw new Error("invalid_tool_arguments"); };
/** Descriptor-only JSON snapshot before native schema validation can format arguments. */
export function prepareStageArguments(schema: Readonly<Record<string, unknown>>, input: unknown): Record<string, unknown> {
  let bytes = 0, nodes = 0;
  function charge(n: number) { bytes += n; if (bytes > RECORDING_BYTES) invalid(); }
  function copy(value: unknown, depth = 0): unknown {
    if (++nodes > 40000 || depth > 16) invalid();
    if (value === null || typeof value === "boolean" || (typeof value === "number" && Number.isFinite(value))) {
      charge(JSON.stringify(value).length); return value;
    }
    if (typeof value === "string") {
      if (value.length > 65536 || !value.isWellFormed()) invalid();
      charge(Buffer.byteLength(JSON.stringify(value))); return value;
    }
    if (Array.isArray(value)) {
      const entries = array(value, 128); charge(2 + entries.length);
      return entries.map(v => copy(v, depth + 1));
    }
    if (!value || typeof value !== "object" || types.isProxy(value)) return invalid();
    const keys = Reflect.ownKeys(value);
    if (keys.length > 16 || keys.some(k => typeof k !== "string" || k.length > 64)) invalid();
    const data = plainData(value, keys as string[]); charge(2 + keys.length);
    const result: Record<string, unknown> = Object.create(null);
    for (const key of keys as string[]) { charge(Buffer.byteLength(JSON.stringify(key)) + 1); result[key] = copy(data[key], depth + 1); }
    return result;
  }
  // The descriptor is already validated/frozen by prepareStageCandidate. This is
  // exactly its finite grammar, not a general JSON Schema implementation.
  function accepts(s: any, value: any): boolean {
    if (s.allOf) return s.type === "object" && value !== null && typeof value === "object" && !Array.isArray(value) && s.allOf.every((n: any) => accepts(n, value));
    if (s.oneOf) return s.oneOf.filter((n: any) => accepts(n, value)).length === 1;
    if (s.anyOf) return s.anyOf.some((n: any) => accepts(n, value));
    if (s.const !== undefined) return s.const === value;
    if (s.enum) return s.enum.includes(value);
    if (s.type === "integer") return Number.isSafeInteger(value) && Number.isFinite(s.minimum) && Number.isFinite(s.maximum) && value >= s.minimum && value <= s.maximum;
    if (s.type === "null") return value === null;
    if (s.type === "string") return typeof value === "string" && [...value].length >= (s.minLength ?? 0) && [...value].length <= s.maxLength && (s.pattern === undefined || (s.pattern === "\\S" && /\S/u.test(value)));
    if (s.type === "array") return Array.isArray(value) && value.length >= (s.minItems ?? 0) && value.length <= s.maxItems && (!s.uniqueItems || new Set(value.map(v => JSON.stringify(v))).size === value.length) && value.every(v => accepts(s.items, v));
    if (s.type === "object") return value !== null && typeof value === "object" && !Array.isArray(value) && s.required.every((k: string) => Object.hasOwn(value, k)) && Object.keys(value).every(k => Object.hasOwn(s.properties, k) && accepts(s.properties[k], value[k]));
    return false;
  }
  try { const captured = copy(input); if (!accepts(schema, captured)) invalid(); return captured as Record<string, unknown>; }
  catch { return invalid(); }
}
