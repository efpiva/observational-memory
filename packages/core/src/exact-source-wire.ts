import { admissionDescriptor, counter, id, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import { invalid } from "./recording-wire.ts";
import { sourceDecimals } from "./memory-record-wire.ts";
import { binding, bounded, coreBinding, coreTarget, verifyMessage } from "./stage-store-wire.ts";
import type { AcceptedSourceBinding } from "./stage-store-wire.ts";
import { coreScope, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";
/** Protected source/container binding, never permission or native-history proof. */
export interface CapturedSourceHeader { readonly scope: RuntimeScope; readonly binding: AcceptedSourceBinding; readonly target: AdmissionDescriptor; readonly captureFormat: "delivered-messages-json-v1" }
export interface CapturedSourceHeaderLookup { readonly upperRevision: string; readonly header: CapturedSourceHeader | null }
export interface BoundCapturedSource { readonly header: CapturedSourceHeader; readonly rawJson: string }
export interface SourceHeaderRequest extends ScopedStoreRequest { sourceId: string; upperRevision: string | null; maxBytes: number }
export interface SourceBoundRequest extends ScopedStoreRequest { header: CapturedSourceHeader; upperRevision: string; maxBytes: number }
export const EXACT_SOURCE_OPERATIONS = ["read_source_header", "read_source_bound"] as const;
export type ExactSourceOperation = typeof EXACT_SOURCE_OPERATIONS[number];
export type ExactSourceReply = CapturedSourceHeaderLookup | BoundCapturedSource | null;
const HEADER = 128 * 1024, BODY = 8 * 1024 * 1024, I64 = "9223372036854775807";
type Data = Record<string, unknown>;
const bytes = (v: unknown) => Buffer.byteLength(JSON.stringify(v));
function coreHeaderBytes(h: CapturedSourceHeader): number {
  const targetDecimals = [h.target.admission.anchor, h.target.terminal].reduce((n, a) => n + Number(a.sequence !== null) + Number(a.messagePosition !== null), 0);
  return bytes({ scope: coreScope(h.scope), binding: coreBinding(h.binding), target: coreTarget(h.target), capture_format: h.captureFormat }) - 2 * (2 + sourceDecimals(h.binding.source) + targetDecimals);
}
export function capturedSourceHeader(input: unknown, scope: RuntimeScope): CapturedSourceHeader {
  const h = plainData(input, ["scope", "binding", "target", "captureFormat"]), s = runtimeScope(h.scope);
  for (const k of scopeKeys) if (s[k] !== scope[k]) invalid();
  const b = binding(h.binding), target = admissionDescriptor(h.target, s as unknown as Data, b.origin.advancementId);
  if (h.captureFormat !== "delivered-messages-json-v1" || bytes(target) > 32768) invalid();
  const header = Object.freeze({ scope: Object.freeze(s), binding: b, target, captureFormat: h.captureFormat });
  if (coreHeaderBytes(header) > HEADER) invalid();
  return header;
}
export function sourceRequestFields(op: ExactSourceOperation): string[] { return [op === "read_source_header" ? "sourceId" : "header", "upperRevision", "maxBytes"]; }
export function captureSourceCommand(op: ExactSourceOperation, r: Data, s: RuntimeScope): Data {
  return { ...(op === "read_source_header" ? { sourceId: id(r.sourceId) } : { header: capturedSourceHeader(r.header, s) }), upperRevision: op === "read_source_header" && r.upperRevision === null ? null : counter(r.upperRevision, I64), maxBytes: bounded(r.maxBytes, op === "read_source_header" ? HEADER : BODY) };
}
export function validateSourceReply(op: ExactSourceOperation, input: unknown, c: Data, s: RuntimeScope): ExactSourceReply {
  const max = c.maxBytes as number;
  if (bytes(input) > max) invalid();
  if (op === "read_source_header") {
    const r = plainData(input, ["upperRevision", "header"]), upperRevision = counter(r.upperRevision, I64);
    if (c.upperRevision !== null && c.upperRevision !== upperRevision) invalid();
    const header = r.header === null ? null : capturedSourceHeader(r.header, s);
    if (header !== null && (header.binding.source.entryId !== c.sourceId || BigInt(header.binding.origin.capturedRevision) > BigInt(upperRevision))) invalid();
    if (Buffer.byteLength('{"upper_revision":') + upperRevision.length + Buffer.byteLength(',"header":') + (header === null ? 4 : coreHeaderBytes(header)) + 1 > max) invalid();
    return Object.freeze({ upperRevision, header });
  }
  if (input === null) return null;
  const r = plainData(input, ["header", "rawJson"]), header = capturedSourceHeader(r.header, s);
  if (JSON.stringify(header) !== JSON.stringify(c.header) || BigInt(header.binding.origin.capturedRevision) > BigInt(c.upperRevision as string)) invalid();
  const rawJson = text(r.rawJson, 4 * 1024 * 1024);
  // Opaque JSON is never parsed or normalized in JS. Recompute the exact Rust
  // selected-source hash; complete capture integrity remains Rust's job.
  verifyMessage(s, rawJson, header.binding);
  if (Buffer.byteLength('{"header":') + coreHeaderBytes(header) + Buffer.byteLength(',"raw_json":') + bytes(rawJson) + 1 > max) invalid();
  return Object.freeze({ header, rawJson });
}
