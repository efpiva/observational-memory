import { isAbsolute } from "node:path";
import { types } from "node:util";
import type { PolicyScope } from "./policy/types.ts";

/** Internal protected metadata only. Scope identity does not authorize access. */
export interface AdmissionReadRequest {
  readonly databasePath: string;
  readonly scope: PolicyScope;
  readonly advancementId: string;
}
export interface AdmissionAnchor {
  agentId: string; nativeStoreId: string; sessionKey: string; sessionId: string;
  nativeGeneration: string | null; entryId: string; sequence: string | null;
  effectiveParentId: string | null; messagePosition: string | null; idempotencyKey: string | null;
}
export interface AdmissionDescriptor {
  advancementId: string;
  owner: { engineId: string; pluginId: string | null };
  admission: { anchor: AdmissionAnchor; logicalTurnId: string; role: "user" };
  terminal: AdmissionAnchor;
  deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256"; value: string };
}
export const READ_ERROR_CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "UNSUPPORTED_SCHEMA", "SCOPE_NOT_FOUND",
  "UNRELATED_DATABASE", "INVALID_STORED_DATA", "STORAGE_FAILURE", "CAPACITY", "NATIVE_FAILURE", "INVALID_REPLY"] as const;
export type ReadErrorCode = typeof READ_ERROR_CODES[number];
export type AdmissionReadResult =
  | { wireVersion: 1; status: "ok"; revision: string; target: { recordedRevision: string; target: AdmissionDescriptor } | null }
  | { wireVersion: 1; status: "error"; code: ReadErrorCode };
type Data = Record<string, unknown>;
export const scopeKeys = ["hostNamespace", "persistenceDomain", "agentId", "nativeStoreId", "sessionKey", "sessionId", "lineageId", "nativeGeneration", "pluginScopeEpoch"] as const;
const anchorKeys = ["agentId", "nativeStoreId", "sessionKey", "sessionId", "nativeGeneration", "entryId", "sequence", "effectiveParentId", "messagePosition", "idempotencyKey"];
const endpointScopeKeys = ["agentId", "nativeStoreId", "sessionKey", "sessionId", "nativeGeneration"] as const;
function invalid(): never { throw new Error("INVALID_DATA"); }
/** No getters, toJSON, class instances, inherited values, symbols or unknown keys. */
export function plainData(value: unknown, keys: readonly string[], optional: readonly string[] = []): Data {
  if (typeof value !== "object" || value === null || types.isProxy(value)) invalid();
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) invalid();
  const ownKeys = Reflect.ownKeys(value);
  if (ownKeys.length > keys.length || ownKeys.some(key => typeof key !== "string" || !keys.includes(key))) invalid();
  const result: Data = Object.create(null);
  for (const key of keys) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor) { if (!optional.includes(key)) invalid(); continue; }
    if (!("value" in descriptor) || !descriptor.enumerable) invalid();
    result[key] = descriptor.value;
  }
  return result;
}
export function text(value: unknown, limit: number, nonblank = true): string {
  if (typeof value !== "string" || value.length > limit || !value.isWellFormed()
    || Buffer.byteLength(value, "utf8") > limit || (nonblank && value.trim().length === 0)) invalid();
  return value;
}
export function id(value: unknown): string { return text(value, 1024); }
export function optionalId(value: unknown): string | null { return value === null ? null : id(value); }
export function counter(value: unknown, maximum: string, positive = false): string {
  if (typeof value !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(value)
    || value.length > maximum.length || (value.length === maximum.length && value > maximum)
    || (positive && value === "0")) invalid();
  return value;
}
const I64_MAX = "9223372036854775807";
const U64_MAX = "18446744073709551615";
export function optionalCounter(value: unknown): string | null { return value === null ? null : counter(value, U64_MAX); }
function ordered(start: string | null, end: string | null): boolean {
  return start === null || end === null || start.length < end.length || (start.length === end.length && start <= end);
}
export function captureRequest(input: unknown): { json: string; scope: Data; advancementId: string } {
  const request = plainData(input, ["databasePath", "scope", "advancementId"]);
  const databasePath = text(request.databasePath, 4096);
  if (!isAbsolute(databasePath) || databasePath.includes("\0")) invalid();
  const rawScope = plainData(request.scope, scopeKeys, ["nativeGeneration"]);
  const scope: Data = Object.create(null);
  for (const key of scopeKeys) scope[key] = key === "nativeGeneration"
    ? (rawScope[key] === undefined ? null : id(rawScope[key])) : id(rawScope[key]);
  const advancementId = id(request.advancementId);
  const envelope = Object.assign(Object.create(null), { wireVersion: 1, databasePath, scope, advancementId });
  const json = JSON.stringify(envelope);
  if (Buffer.byteLength(json) > 32 * 1024) invalid();
  return { json, scope, advancementId };
}
function anchor(input: unknown, scope: Data): AdmissionAnchor {
  const a = plainData(input, anchorKeys);
  for (const key of endpointScopeKeys) {
    a[key] = key === "nativeGeneration" ? optionalId(a[key]) : id(a[key]);
    if (a[key] !== scope[key]) invalid();
  }
  a.entryId = id(a.entryId);
  for (const key of ["effectiveParentId", "idempotencyKey"]) a[key] = optionalId(a[key]);
  for (const key of ["sequence", "messagePosition"]) a[key] = optionalCounter(a[key]);
  return { ...a } as unknown as AdmissionAnchor;
}
export function validateReply(input: unknown, request: ReturnType<typeof captureRequest>): AdmissionReadResult {
  if (typeof input !== "string" || input.length > 64 * 1024 || !input.isWellFormed() || Buffer.byteLength(input) > 64 * 1024) invalid();
  const parsed: unknown = JSON.parse(input);
  const status = plainData(parsed, ["wireVersion", "status", "revision", "target", "code"], ["revision", "target", "code"]);
  if (status.wireVersion !== 1) invalid();
  if (status.status === "error") {
    const e = plainData(parsed, ["wireVersion", "status", "code"]);
    if (!READ_ERROR_CODES.includes(e.code as ReadErrorCode) || e.code === "INVALID_REPLY") invalid();
    return { wireVersion: 1, status: "error", code: e.code as ReadErrorCode };
  }
  const r = plainData(parsed, ["wireVersion", "status", "revision", "target"]);
  if (r.status !== "ok") invalid();
  const revision = counter(r.revision, I64_MAX);
  if (r.target === null) return { wireVersion: 1, status: "ok", revision, target: null };
  const recorded = plainData(r.target, ["recordedRevision", "target"]);
  const recordedRevision = counter(recorded.recordedRevision, I64_MAX, true);
  if (!ordered(recordedRevision, revision)) invalid();
  return { wireVersion: 1, status: "ok", revision, target: { recordedRevision, target: admissionDescriptor(recorded.target, request.scope, request.advancementId) } };
}
/** Owned strict descriptor validation shared by protected persistence boundaries. */
export function admissionDescriptor(input: unknown, scope: Data, expectedId?: string): AdmissionDescriptor {
  const t = plainData(input, ["advancementId", "owner", "admission", "terminal", "deliveredMessagesDigest"]);
  const advancementId = id(t.advancementId);
  if (expectedId !== undefined && advancementId !== expectedId) invalid();
  const owner = plainData(t.owner, ["engineId", "pluginId"]);
  const admission = plainData(t.admission, ["anchor", "logicalTurnId", "role"]);
  if (admission.role !== "user") invalid();
  const start = anchor(admission.anchor, scope);
  const terminal = anchor(t.terminal, scope);
  if (!ordered(start.sequence, terminal.sequence) || !ordered(start.messagePosition, terminal.messagePosition)) invalid();
  const digest = plainData(t.deliveredMessagesDigest, ["scheme", "value"]);
  if (digest.scheme !== "delivered-messages-json-v1-sha256" || typeof digest.value !== "string" || !/^[0-9a-f]{64}$/.test(digest.value)) invalid();
  return {
    advancementId, owner: { engineId: id(owner.engineId), pluginId: optionalId(owner.pluginId) },
    admission: { anchor: start, logicalTurnId: id(admission.logicalTurnId), role: "user" }, terminal,
    deliveredMessagesDigest: { scheme: digest.scheme, value: digest.value },
  };
}
export function failure(code: ReadErrorCode): AdmissionReadResult { return { wireVersion: 1, status: "error", code }; }
export function nativeFailure(error: unknown): AdmissionReadResult {
  // Read only an own data property, never arbitrary exception text or getters.
  try {
    if (typeof error === "object" && error !== null && !types.isProxy(error)) {
      const message = Object.getOwnPropertyDescriptor(error, "message");
      if (message && "value" in message && ["CAPACITY", "INVALID_REQUEST", "NATIVE_FAILURE"].includes(message.value)) {
        return failure(message.value as ReadErrorCode);
      }
    }
  } catch { /* Unknown native failures stay fixed-code failures. */ }
  return failure("NATIVE_FAILURE");
}
