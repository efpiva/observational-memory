import { types } from "node:util";
import { plainData, text } from "./admission-wire.ts";
import { array } from "./recording-wire.ts";
import { JSON_CODES, JSON_WIRE_BYTES, paths } from "./source-json.ts";
import type { JsonCode, JsonPath } from "./source-json.ts";
const MAX_BYTES = 2 * 1024 * 1024;
export interface SourceFields {
  readonly sourceId: string; readonly capturedJson: string;
  readonly objectPaths: readonly JsonPath[]; readonly valuePaths: readonly JsonPath[]; readonly excludedPaths: readonly JsonPath[];
}
export interface SourcePrepareRequest { readonly sources: readonly SourceFields[]; readonly maxOutputBytes: number }
export interface ExcludedPaths { readonly sourceId: string; readonly paths: readonly JsonPath[] }
export type SourcePrepareResult = Readonly<{ wireVersion: 1; status: "ok"; body: string; bodyBytes: number; excluded: readonly ExcludedPaths[] }>
  | Readonly<{ wireVersion: 1; status: "error"; code: JsonCode }>;
const failure = (code: JsonCode): SourcePrepareResult => Object.freeze({ wireVersion: 1, status: "error", code });
function invalid(): never { throw new Error("INVALID_DATA"); }
function samePath(a: JsonPath, b: JsonPath): boolean { return a.length === b.length && a.every((v, i) => v === b[i]); }
function freezePaths(p: (string | number)[][]): readonly JsonPath[] { return Object.freeze(p.map(path => Object.freeze(path))); }
/** Shared structural capture only; extraction stays Rust-owned. */
export function captureSourceFields(input: unknown): SourceFields[] {
    let captures = 0; let count = 0; const ids = new Set<string>();
    const sources = array(input, 16).map(value => {
      const s = plainData(value, ["sourceId", "capturedJson", "objectPaths", "valuePaths", "excludedPaths"]);
      const sourceId = text(s.sourceId, 1024); const capturedJson = text(s.capturedJson, MAX_BYTES, false);
      if (ids.has(sourceId)) invalid(); ids.add(sourceId);
      captures += Buffer.byteLength(capturedJson); if (captures > MAX_BYTES) invalid();
      const objectPaths = paths(s.objectPaths); const valuePaths = paths(s.valuePaths); const excludedPaths = paths(s.excludedPaths);
      count += objectPaths.length + valuePaths.length + excludedPaths.length;
      if (count > 512 || valuePaths.length === 0) invalid();
      const partition = [...valuePaths, ...excludedPaths];
      partition.forEach((p, i) => {
        if (p.length === 0 || partition.slice(0, i).some(other => p.every((v, j) => v === other[j]) || other.every((v, j) => v === p[j]))) invalid();
      });
      return { sourceId, capturedJson, objectPaths, valuePaths, excludedPaths };
    });
    if (sources.length === 0) invalid();
    return sources;
}
/** Pure protected-data boundary. Envelope validation does not authenticate extraction or authorize exposure. */
export async function prepareSourceFields(native: (wire: string) => unknown, input: SourcePrepareRequest): Promise<SourcePrepareResult> {
  let wire: string; let sources: SourceFields[]; let maxOutputBytes: number;
  try {
    const request = plainData(input, ["sources", "maxOutputBytes"]);
    if (typeof request.maxOutputBytes !== "number" || !Number.isInteger(request.maxOutputBytes) || request.maxOutputBytes < 1 || request.maxOutputBytes > MAX_BYTES) invalid();
    maxOutputBytes = request.maxOutputBytes;
    sources = captureSourceFields(request.sources);
    wire = JSON.stringify({ wireVersion: 1, sources, maxOutputBytes });
    if (Buffer.byteLength(wire) > JSON_WIRE_BYTES) invalid();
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
    const r = plainData(parsed, ["wireVersion", "status", "body", "bodyBytes", "excluded", "code"], ["body", "bodyBytes", "excluded", "code"]);
    if (r.wireVersion !== 1) invalid();
    if (r.status === "error") {
      plainData(parsed, ["wireVersion", "status", "code"]);
      if (!JSON_CODES.includes(r.code as JsonCode) || r.code === "INVALID_REPLY") invalid();
      return failure(r.code as JsonCode);
    }
    plainData(parsed, ["wireVersion", "status", "body", "bodyBytes", "excluded"]);
    if (r.status !== "ok") invalid();
    const body = text(r.body, maxOutputBytes, false); const bodyBytes = Buffer.byteLength(body);
    if (r.bodyBytes !== bodyBytes) invalid();
    const envelope = plainData(JSON.parse(body), ["format", "sources"]);
    if (envelope.format !== "om-source-fields-v1") invalid();
    const returned = array(envelope.sources, 16); if (returned.length !== sources.length) invalid();
    returned.forEach((source, i) => {
      const s = plainData(source, ["sourceId", "fields"]); const expected = sources[i];
      if (s.sourceId !== expected.sourceId) invalid();
      const fields = array(s.fields, 512); if (fields.length !== expected.valuePaths.length) invalid();
      fields.forEach((field, j) => {
        const f = plainData(field, ["path", "valueJson"]);
        if (!samePath(paths([f.path])[0], expected.valuePaths[j])) invalid();
        JSON.parse(text(f.valueJson, MAX_BYTES, false)); // Syntax only. Preserve the original valueJson spelling in body.
      });
    });
    const rows = array(r.excluded, 16); if (rows.length !== sources.length) invalid();
    const excluded = Object.freeze(rows.map((row, i) => {
      const e = plainData(row, ["sourceId", "paths"]); const expected = sources[i];
      const actual = paths(e.paths);
      if (e.sourceId !== expected.sourceId || actual.length !== expected.excludedPaths.length || actual.some((p, j) => !samePath(p, expected.excludedPaths[j]))) invalid();
      return Object.freeze({ sourceId: expected.sourceId, paths: freezePaths(actual) });
    }));
    return Object.freeze({ wireVersion: 1, status: "ok", body, bodyBytes, excluded });
  } catch { return failure("INVALID_REPLY"); }
}
