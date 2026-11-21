import { createHash } from "node:crypto";
import { counter, id, plainData, scopeKeys } from "./admission-wire.ts";
import { classification, invalid } from "./recording-wire.ts";
import { coreClassification, coreRecordPayload, memoryRecord } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import type { Classification } from "./policy/types.ts";
import { coreScope, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";

/** Protected persistence binding, not permission to read the committed payload. */
export interface RecordHeader {
  readonly scope: RuntimeScope; readonly id: string; readonly kind: "observation" | "reflection";
  readonly createdRevision: string; readonly appendOrdinal: string;
  readonly admittedClassification: Classification; readonly payloadDigest: string;
}
export interface RecordHeaderRequest extends ScopedStoreRequest { recordId: string; upperRevision: string | null; maxBytes: number }
export interface RecordBoundRequest extends ScopedStoreRequest { header: RecordHeader; upperRevision: string; maxBytes: number }
export interface RecordHeaderLookup { readonly upperRevision: string; readonly header: RecordHeader | null }
export interface BoundRecord { readonly header: RecordHeader; readonly record: MemoryRecord }
export const EXACT_RECORD_OPERATIONS = ["read_record_header", "read_record_bound"] as const;
export type ExactRecordOperation = typeof EXACT_RECORD_OPERATIONS[number];
export type ExactRecordReply = RecordHeaderLookup | BoundRecord | null;
const HEADER_BYTES = 1024 * 1024, BODY_BYTES = 2 * 1024 * 1024, I64 = "9223372036854775807";
type Data = Record<string, unknown>;
function revision(v: unknown): string { return counter(v, I64); }
function sameScope(a: RuntimeScope, b: RuntimeScope): void { for (const key of scopeKeys) if (a[key] !== b[key]) invalid(); }
function same(a: unknown, b: unknown): boolean { return JSON.stringify(a) === JSON.stringify(b); }
function bytes(v: unknown): number { return Buffer.byteLength(JSON.stringify(v)); }
export function coreHeader(h: RecordHeader) {
  return { scope: coreScope(h.scope), id: h.id, kind: h.kind === "observation" ? "Observation" : "Reflection", created_revision: h.createdRevision, append_ordinal: h.appendOrdinal, admitted_classification: coreClassification(h.admittedClassification), payload_digest: h.payloadDigest };
}
function coreHeaderBytes(h: RecordHeader): number { return bytes(coreHeader(h)) - 4; }
export function recordHeader(input: unknown, scope: RuntimeScope): RecordHeader {
  const h = plainData(input, ["scope", "id", "kind", "createdRevision", "appendOrdinal", "admittedClassification", "payloadDigest"]);
  const s = runtimeScope(h.scope); sameScope(s, scope);
  if (h.kind !== "observation" && h.kind !== "reflection") invalid();
  if (typeof h.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(h.payloadDigest)) invalid();
  const header = Object.freeze({ scope: Object.freeze(s), id: id(h.id), kind: h.kind, createdRevision: counter(h.createdRevision, I64, true), appendOrdinal: counter(h.appendOrdinal, "63"), admittedClassification: classification(h.admittedClassification), payloadDigest: h.payloadDigest });
  if (coreHeaderBytes(header) > HEADER_BYTES || Buffer.byteLength(JSON.stringify(coreClassification(header.admittedClassification))) > 512 * 1024) invalid();
  return header;
}
export function exactRequestFields(operation: ExactRecordOperation): string[] {
  return operation === "read_record_header" ? ["recordId", "upperRevision", "maxBytes"] : ["header", "upperRevision", "maxBytes"];
}
export function captureExactCommand(operation: ExactRecordOperation, input: Data, scope: RuntimeScope): Data {
  const upperRevision = input.upperRevision === null && operation === "read_record_header" ? null : revision(input.upperRevision);
  const ceiling = operation === "read_record_header" ? HEADER_BYTES : BODY_BYTES;
  if (typeof input.maxBytes !== "number" || !Number.isSafeInteger(input.maxBytes) || input.maxBytes < 1 || input.maxBytes > ceiling) invalid();
  return { ...(operation === "read_record_header" ? { recordId: id(input.recordId) } : { header: recordHeader(input.header, scope) }), upperRevision, maxBytes: input.maxBytes };
}
export function validateExactReply(operation: ExactRecordOperation, input: unknown, command: Data, scope: RuntimeScope): ExactRecordReply {
  const maxBytes = command.maxBytes as number;
  if (bytes(input) > maxBytes) invalid();
  if (operation === "read_record_header") {
    const r = plainData(input, ["upperRevision", "header"]), upperRevision = revision(r.upperRevision);
    if (command.upperRevision !== null && upperRevision !== command.upperRevision) invalid();
    const header = r.header === null ? null : recordHeader(r.header, scope);
    if (header !== null && (header.id !== command.recordId || BigInt(header.createdRevision) > BigInt(upperRevision))) invalid();
    // Core counters are unquoted numbers. Enforce both result encodings.
    const coreBytes = Buffer.byteLength('{"upper_revision":') + upperRevision.length + Buffer.byteLength(',"header":') + (header === null ? 4 : coreHeaderBytes(header)) + 1;
    if (coreBytes > maxBytes) invalid();
    return Object.freeze({ upperRevision, header });
  }
  if (input === null) return null;
  return captureBoundRecord(input, scope, command.header as RecordHeader, command.upperRevision as string, maxBytes);
}
/** Capture own data before any encoding; exact payload/header correspondence, not authority. */
export function captureBoundRecord(input: unknown, scope: RuntimeScope, expected: RecordHeader, upperRevision: string, maxBytes = BODY_BYTES): BoundRecord {
  const r = plainData(input, ["header", "record"]), header = recordHeader(r.header, scope);
  if (!same(header, expected) || BigInt(header.createdRevision) > BigInt(upperRevision)) invalid();
  const record = memoryRecord(r.record);
  const kind = record.derivation.kind === "observation" || record.derivation.kind === "consolidated_observation" ? "observation" : "reflection";
  if (record.id !== header.id || kind !== header.kind || !same(record.metadata.admittedClassification, header.admittedClassification)) invalid();
  const payload = coreRecordPayload(record);
  if (Buffer.byteLength(payload) > 512 * 1024 || Buffer.byteLength('{"header":') + coreHeaderBytes(header) + Buffer.byteLength(',"record":') + Buffer.byteLength(payload) + 1 > maxBytes) invalid();
  const digest = `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(payload).digest("hex")}`;
  if (digest !== header.payloadDigest) invalid();
  const result = Object.freeze({ header, record });
  if (bytes(result) > maxBytes) invalid();
  return result;
}
