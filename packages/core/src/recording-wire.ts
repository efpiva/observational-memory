import { types } from "node:util";
import { counter, id, optionalCounter, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { Classification, ClassificationBasis, PolicyScope } from "./policy/types.ts";

export const RECORDING_BYTES = 512 * 1024;
export type RecorderStage = "observer" | "reflector";
export type RecorderTerminal = "clean" | "failure" | "cancelled" | "length" | "nonterminal";
export type EvidenceTimestamp = { readonly kind: "unknown" } | { readonly kind: "unix_millis"; readonly value: string };
export interface RecorderSource {
  readonly entryId: string; readonly contentDigest: string; readonly parentEntryId: string | null;
  readonly sequence: string | null; readonly timestamp: EvidenceTimestamp;
}
export type RecorderReference =
  | { readonly kind: "source"; readonly scope: PolicyScope; readonly source: RecorderSource }
  | { readonly kind: "memory"; readonly scope: PolicyScope; readonly id: string; readonly recordKind: "observation" | "reflection" };
export interface RecorderRequest { readonly scope: PolicyScope; readonly stage: RecorderStage; readonly references: readonly RecorderReference[] }
export const RECORDING_CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "INVALID_SCOPE", "FOREIGN_SCOPE", "INVALID_REFERENCE", "DUPLICATE_REFERENCE", "TOO_LARGE", "INVALID_JSON", "INVALID_DRAFT", "INVALID_CLASSIFICATION", "INVALID_CITATION", "UNKNOWN_CITATION", "WRONG_KIND", "DUPLICATE_CITATION", "CAPACITY", "BUSY", "CLOSED", "NATIVE_FAILURE", "INVALID_REPLY"] as const;
export type RecorderCode = typeof RECORDING_CODES[number];
export interface RecorderFailure { readonly wireVersion: 1; readonly status: "error"; readonly code: RecorderCode; readonly index?: number }
export type PreflightResult = RecorderFailure | { readonly wireVersion: 1; readonly status: "ok" };
export type SubmitResult = RecorderFailure | { readonly wireVersion: 1; readonly status: "complete"; readonly count: number } | { readonly wireVersion: 1; readonly status: "incomplete" | "cannot_fit" };
export interface DraftFields { readonly text: string; readonly importance: "critical" | "high" | "medium" | "low"; readonly proposedClassification: Classification }
export type RecorderDraft = DraftFields & (
  { readonly sources: readonly RecorderSource[] } |
  { readonly observations: readonly { readonly scope: PolicyScope; readonly id: string; readonly recordKind: "observation" }[] });
export type FinishResult = RecorderFailure
  | { readonly wireVersion: 1; readonly status: "draft"; readonly scope: PolicyScope; readonly stage: RecorderStage; readonly records: readonly RecorderDraft[] }
  | { readonly wireVersion: 1; readonly status: "no_submission" | "rejected" | "incomplete" | "cannot_fit" }
  | { readonly wireVersion: 1; readonly status: "withheld"; readonly reason: Exclude<RecorderTerminal, "clean"> };
export interface RecorderInvocation {
  preflight(ids: readonly string[]): Promise<PreflightResult>;
  /** Passed unchanged to Rust. This is model JSON, not the policy kind wire. */
  submit(modelJson: string): Promise<SubmitResult>;
  finish(terminal: RecorderTerminal): Promise<FinishResult>;
  abandon(): void;
}
export type CreateRecorderResult = RecorderFailure | { readonly wireVersion: 1; readonly status: "created"; readonly recorder: RecorderInvocation };

type Data = Record<string, unknown>;
export function invalid(): never { throw new Error("INVALID_DATA"); }
export function boundedString(value: unknown): string { return text(value, RECORDING_BYTES, false); }
export function array(input: unknown, maximum: number): unknown[] {
  if (!Array.isArray(input) || types.isProxy(input) || Object.getPrototypeOf(input) !== Array.prototype || input.length > maximum) invalid();
  if (Reflect.ownKeys(input).length !== input.length + 1) invalid();
  return Array.from({ length: input.length }, (_, i) => {
    const d = Object.getOwnPropertyDescriptor(input, String(i));
    if (!d || !("value" in d) || !d.enumerable) invalid();
    return d.value;
  });
}
export function scope(input: unknown, wire: boolean): Data {
  const s = plainData(input, scopeKeys, wire ? [] : ["nativeGeneration"]);
  const result: Data = Object.create(null);
  for (const key of scopeKeys) result[key] = key === "nativeGeneration"
    ? (wire ? optionalId(s[key]) : s[key] === undefined ? null : id(s[key])) : id(s[key]);
  return result;
}
export function policyScope(s: Data): PolicyScope { return Object.freeze({ ...s, nativeGeneration: s.nativeGeneration === null ? undefined : s.nativeGeneration }) as unknown as PolicyScope; }
export function same(a: unknown, b: unknown): boolean { return JSON.stringify(a) === JSON.stringify(b); }
export function timestamp(input: unknown): EvidenceTimestamp {
  const t = plainData(input, ["kind", "value"], ["value"]);
  if (t.kind === "unknown") { plainData(input, ["kind"]); return Object.freeze({ kind: "unknown" }); }
  if (t.kind !== "unix_millis") invalid();
  const value = t.value;
  if (typeof value !== "string") invalid();
  if (value.startsWith("-")) {
    const magnitude = counter(value.slice(1), "9223372036854775808", true);
    return Object.freeze({ kind: "unix_millis", value: `-${magnitude}` });
  }
  return Object.freeze({ kind: "unix_millis", value: counter(value, "9223372036854775807") });
}
export function source(input: unknown): RecorderSource {
  const s = plainData(input, ["entryId", "contentDigest", "parentEntryId", "sequence", "timestamp"]);
  return Object.freeze({ entryId: id(s.entryId), contentDigest: id(s.contentDigest), parentEntryId: optionalId(s.parentEntryId), sequence: optionalCounter(s.sequence), timestamp: timestamp(s.timestamp) });
}
export function classification(input: unknown): Classification {
  const c = plainData(input, ["kind", "catalogId", "labelIds", "basis", "explanation"], ["catalogId", "labelIds", "basis", "explanation"]);
  if (c.kind === "not_configured") { plainData(input, ["kind"]); return Object.freeze({ kind: "not_configured" }); }
  plainData(input, ["kind", "catalogId", "labelIds", "basis", "explanation"]);
  if (c.kind !== "classified" && c.kind !== "uncertain") invalid();
  const labelIds = Object.freeze(array(c.labelIds, 128).map(id));
  if (new Set(labelIds).size !== labelIds.length) invalid();
  if (c.basis !== null && c.basis !== "inherited" && c.basis !== "inferred" && c.basis !== "mixed") invalid();
  if (c.kind === "classified") {
    if (c.basis === null || labelIds.length === 0) invalid();
    return Object.freeze({ kind: "classified", catalogId: id(c.catalogId), labelIds, basis: c.basis as ClassificationBasis, explanation: c.explanation === null ? null : text(c.explanation, 8192, false) });
  }
  const catalogId = optionalId(c.catalogId);
  if (labelIds.length && catalogId === null) invalid();
  return Object.freeze({ kind: "uncertain", catalogId, labelIds, basis: c.basis as ClassificationBasis | null, explanation: text(c.explanation, 8192) });
}
export function captureRecorder(input: unknown) {
  const r = plainData(input, ["scope", "stage", "references"]);
  if (r.stage !== "observer" && r.stage !== "reflector") invalid();
  const capturedScope = scope(r.scope, false);
  const references = array(r.references, 128).map(input => {
    const r = plainData(input, ["kind", "scope", "source", "id", "recordKind"], ["source", "id", "recordKind"]);
    const referenceScope = scope(r.scope, false);
    // Structural scope/kind/duplicate admission remains Rust-owned. Capture only wire data.
    if (r.kind === "source") {
      plainData(input, ["kind", "scope", "source"]);
      return Object.freeze({ kind: "source" as const, scope: referenceScope, source: source(r.source) });
    }
    if (r.kind !== "memory" || (r.recordKind !== "observation" && r.recordKind !== "reflection")) invalid();
    plainData(input, ["kind", "scope", "id", "recordKind"]);
    return Object.freeze({ kind: "memory" as const, scope: referenceScope, id: id(r.id), recordKind: r.recordKind });
  });
  const captured: { scope: Data; stage: RecorderStage; references: typeof references } = { scope: capturedScope, stage: r.stage, references };
  const json = boundedString(JSON.stringify({ wireVersion: 1, ...captured }));
  return { ...captured, json };
}
export type CapturedRecorder = ReturnType<typeof captureRecorder>;
export function capturePreflight(input: unknown): string {
  return boundedString(JSON.stringify({ wireVersion: 1, ids: array(input, 128).map(id) }));
}
export function terminal(input: unknown): RecorderTerminal {
  if (input !== "clean" && input !== "failure" && input !== "cancelled" && input !== "length" && input !== "nonterminal") invalid();
  return input;
}
export function recorderFailure(code: RecorderCode): RecorderFailure { return { wireVersion: 1, status: "error", code }; }
export function nativeCode(error: unknown): RecorderCode {
  if (typeof error === "object" && error !== null && !types.isProxy(error)) {
    const d = Object.getOwnPropertyDescriptor(error, "message");
    if (d && "value" in d && RECORDING_CODES.includes(d.value)) return d.value as RecorderCode;
  }
  return "NATIVE_FAILURE";
}
const indexed = ["FOREIGN_SCOPE", "INVALID_REFERENCE", "DUPLICATE_REFERENCE", "INVALID_DRAFT", "INVALID_CLASSIFICATION", "INVALID_CITATION", "UNKNOWN_CITATION", "WRONG_KIND", "DUPLICATE_CITATION"];
export function validateRecordingError(parsed: unknown, allowed: readonly string[]): RecorderFailure {
  const r = plainData(parsed, ["wireVersion", "status", "code", "index"], ["index"]);
  if (r.wireVersion !== 1 || r.status !== "error" || !allowed.includes(r.code as string)) invalid();
  if (indexed.includes(r.code as string) !== (r.index !== undefined)) invalid();
  if (r.index !== undefined && (!Number.isInteger(r.index) || (r.index as number) < 0 || (r.index as number) >= 128)) invalid();
  return { ...recorderFailure(r.code as RecorderCode), ...(r.index === undefined ? {} : { index: r.index as number }) };
}
export function validateRecorderReply(input: unknown, operation: "preflight" | "submit"): PreflightResult | SubmitResult;
export function validateRecorderReply(input: unknown, operation: "preflight" | "submit" | "finish", captured: CapturedRecorder, ending?: RecorderTerminal): PreflightResult | SubmitResult | FinishResult;
export function validateRecorderReply(input: unknown, operation: "preflight" | "submit" | "finish", captured?: CapturedRecorder, ending?: RecorderTerminal): PreflightResult | SubmitResult | FinishResult {
  const parsed: unknown = JSON.parse(boundedString(input));
  const r = plainData(parsed, ["wireVersion", "status", "code", "index", "count", "reason", "scope", "stage", "records"], ["code", "index", "count", "reason", "scope", "stage", "records"]);
  if (r.wireVersion !== 1) invalid();
  if (r.status === "error") {
    plainData(parsed, ["wireVersion", "status", "code", "index"], ["index"]);
    const allowed = operation === "preflight"
      ? ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "TOO_LARGE", "INVALID_CITATION", "UNKNOWN_CITATION", "WRONG_KIND", "DUPLICATE_CITATION", "BUSY", "CLOSED", "NATIVE_FAILURE"]
      : operation === "submit"
        ? ["TOO_LARGE", "INVALID_JSON", "INVALID_DRAFT", "INVALID_CLASSIFICATION", "INVALID_CITATION", "UNKNOWN_CITATION", "WRONG_KIND", "DUPLICATE_CITATION", "BUSY", "CLOSED", "NATIVE_FAILURE"]
        : ["TOO_LARGE", "BUSY", "CLOSED", "NATIVE_FAILURE"];
    return validateRecordingError(parsed, allowed);
  }
  if (operation === "preflight") {
    plainData(parsed, ["wireVersion", "status"]); if (r.status !== "ok") invalid(); return { wireVersion: 1, status: "ok" };
  }
  if (operation === "submit") {
    if (r.status === "complete") {
      plainData(parsed, ["wireVersion", "status", "count"]);
      if (!Number.isInteger(r.count) || (r.count as number) < 0 || (r.count as number) > 64) invalid();
      return { wireVersion: 1, status: "complete", count: r.count as number };
    }
    plainData(parsed, ["wireVersion", "status"]);
    if (r.status !== "incomplete" && r.status !== "cannot_fit") invalid();
    return { wireVersion: 1, status: r.status };
  }
  if (r.status === "withheld") {
    plainData(parsed, ["wireVersion", "status", "reason"]);
    const reason = terminal(r.reason); if (reason === "clean" || reason !== ending) invalid();
    return { wireVersion: 1, status: "withheld", reason };
  }
  if (ending !== "clean") invalid();
  if (r.status !== "draft") {
    plainData(parsed, ["wireVersion", "status"]);
    if (r.status !== "no_submission" && r.status !== "rejected" && r.status !== "incomplete" && r.status !== "cannot_fit") invalid();
    return { wireVersion: 1, status: r.status };
  }
  plainData(parsed, ["wireVersion", "status", "scope", "stage", "records"]);
  if (!captured) invalid();
  const returnedScope = scope(r.scope, true);
  if (!same(returnedScope, captured.scope) || r.stage !== captured.stage) invalid();
  let textBytes = 0;
  const records = array(r.records, 64).map(input => {
    const referencesKey = captured.stage === "observer" ? "sources" : "observations";
    const d = plainData(input, ["text", "importance", "proposedClassification", referencesKey]);
    const draftText = text(d.text, 64 * 1024); textBytes += Buffer.byteLength(draftText);
    if (textBytes > 64 * 1024 || !["critical", "high", "medium", "low"].includes(d.importance as string)) invalid();
    const fields: DraftFields = { text: draftText, importance: d.importance as DraftFields["importance"], proposedClassification: classification(d.proposedClassification) };
    const seen = new Set<string>();
    const refs = array(d[referencesKey], 128);
    if (!refs.length) invalid();
    if (captured.stage === "observer") {
      const sources = refs.map(input => {
        const s = source(input);
        const original = captured.references.find(r => r.kind === "source" && r.source.entryId === s.entryId);
        if (!original || original.kind !== "source" || !same(s, original.source) || seen.has(s.entryId)) invalid();
        seen.add(s.entryId); return s;
      });
      return Object.freeze({ ...fields, sources: Object.freeze(sources) });
    }
    const observations = refs.map(input => {
      const o = plainData(input, ["scope", "id", "recordKind"]);
      const referenceScope = scope(o.scope, true); const referenceId = id(o.id);
      if (!same(referenceScope, captured.scope) || o.recordKind !== "observation" || seen.has(referenceId) || !captured.references.some(r => r.kind === "memory" && r.id === referenceId && r.recordKind === "observation")) invalid();
      seen.add(referenceId);
      return Object.freeze({ scope: policyScope(referenceScope), id: referenceId, recordKind: "observation" as const });
    });
    return Object.freeze({ ...fields, observations: Object.freeze(observations) });
  });
  return Object.freeze({ wireVersion: 1, status: "draft", scope: policyScope(returnedScope), stage: captured.stage, records: Object.freeze(records) });
}
