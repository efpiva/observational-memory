import { id, plainData, text } from "./admission-wire.ts";
import { array, boundedString, classification, invalid, policyScope, same, scope, terminal, validateRecordingError } from "./recording-wire.ts";
import type { DraftFields, PreflightResult, RecorderFailure, RecorderTerminal } from "./recording-wire.ts";
import type { PolicyScope } from "./policy/types.ts";

export type MaintenanceRecorderStage = "observation_maintenance" | "reflection_maintenance";
export interface FullReadReference {
  readonly scope: PolicyScope; readonly id: string; readonly recordKind: "observation" | "reflection";
  readonly state: "active" | "removed" | "archived_by_reset";
}
export interface MaintenanceRecorderRequest { readonly scope: PolicyScope; readonly stage: MaintenanceRecorderStage; readonly references: readonly FullReadReference[] }
export type MaintenanceReplacementFor<R> = { readonly kind: "existing"; readonly reference: R } | { readonly kind: "addition"; readonly localKey: string };
export type MaintenanceChangeFor<R> = { readonly target: R; readonly action:
  | { readonly action: "restore"; readonly rationale: string }
  | { readonly action: "remove"; readonly reason: "duplicate" | "superseded" | "low_value"; readonly rationale: string; readonly replacements: readonly MaintenanceReplacementFor<R>[] } };
export type MaintenanceAdditionFor<R> = DraftFields & { readonly localKey: string; readonly parents: readonly R[] };
export type MaintenanceReplacement = MaintenanceReplacementFor<FullReadReference>;
export type MaintenanceChange = MaintenanceChangeFor<FullReadReference>;
export type MaintenanceAddition = MaintenanceAdditionFor<FullReadReference>;
export type MaintenanceSubmitResult = RecorderFailure | { readonly wireVersion: 1; readonly status: "complete"; readonly additions: number; readonly changes: number } | { readonly wireVersion: 1; readonly status: "incomplete" | "cannot_fit" };
export type MaintenanceFinishResult = RecorderFailure
  | { readonly wireVersion: 1; readonly status: "draft"; readonly scope: PolicyScope; readonly stage: MaintenanceRecorderStage; readonly additions: readonly MaintenanceAddition[]; readonly changes: readonly MaintenanceChange[] }
  | { readonly wireVersion: 1; readonly status: "no_submission" | "rejected" | "incomplete" | "cannot_fit" }
  | { readonly wireVersion: 1; readonly status: "withheld"; readonly reason: Exclude<RecorderTerminal, "clean"> };
export interface MaintenanceRecorderInvocation {
  registerFullReads(references: readonly FullReadReference[]): Promise<PreflightResult>;
  preflight(ids: readonly string[]): Promise<PreflightResult>;
  submit(modelJson: string): Promise<MaintenanceSubmitResult>;
  finish(ending: RecorderTerminal): Promise<MaintenanceFinishResult>;
  abandon(): void;
}
export type CreateMaintenanceRecorderResult = RecorderFailure | { readonly wireVersion: 1; readonly status: "created"; readonly recorder: MaintenanceRecorderInvocation };
function fullRead(input: unknown, wire: boolean) {
  const r = plainData(input, ["scope", "id", "recordKind", "state"]);
  if ((r.recordKind !== "observation" && r.recordKind !== "reflection") || !["active", "removed", "archived_by_reset"].includes(r.state as string)) invalid();
  return Object.freeze({ scope: scope(r.scope, wire), id: id(r.id), recordKind: r.recordKind, state: r.state as FullReadReference["state"] });
}
export function captureFullReads(input: unknown) {
  const references = array(input, 128).map(r => fullRead(r, false));
  return { references, json: boundedString(JSON.stringify({ wireVersion: 1, references: references.map(r => ({ kind: "full_read", ...r })) })) };
}
export function captureMaintenanceRecorder(input: unknown) {
  const r = plainData(input, ["scope", "stage", "references"]);
  if (r.stage !== "observation_maintenance" && r.stage !== "reflection_maintenance") invalid();
  const capturedScope = scope(r.scope, false);
  const { references } = captureFullReads(r.references);
  return { scope: capturedScope, stage: r.stage as MaintenanceRecorderStage, references,
    json: boundedString(JSON.stringify({ wireVersion: 1, scope: capturedScope, stage: r.stage, references: references.map(r => ({ kind: "full_read", ...r })) })) };
}
export type CapturedMaintenanceRecorder = ReturnType<typeof captureMaintenanceRecorder>;
/** Verify an alleged native success before trusting a prospective inventory. Rust owns refusal. */
export function registeredInventory(captured: CapturedMaintenanceRecorder, added: ReturnType<typeof captureFullReads>["references"]) {
  const next = [...captured.references]; const seen = new Set<string>();
  const ownKind = captured.stage === "observation_maintenance" ? "observation" : "reflection";
  for (const r of added) {
    if (!same(r.scope, captured.scope) || r.recordKind !== ownKind || seen.has(r.id)) invalid();
    seen.add(r.id);
    const prior = next.find(p => p.id === r.id);
    if (prior ? !same(prior, r) : false) invalid();
    if (!prior) next.push(r);
  }
  if (next.length > 128) invalid();
  boundedString(JSON.stringify({ wireVersion: 1, scope: captured.scope, stage: captured.stage, references: next.map(r => ({ kind: "full_read", ...r })) }));
  return next;
}
export function validateMaintenanceReply(input: unknown, operation: "registerFullReads" | "preflight" | "submit" | "finish", captured: CapturedMaintenanceRecorder | undefined, ending?: RecorderTerminal): PreflightResult | MaintenanceSubmitResult | MaintenanceFinishResult {
  const parsed: unknown = JSON.parse(boundedString(input));
  const r = plainData(parsed, ["wireVersion", "status", "code", "index", "additions", "changes", "scope", "stage", "reason"], ["code", "index", "additions", "changes", "scope", "stage", "reason"]);
  if (r.wireVersion !== 1) invalid();
  if (r.status === "error") {
    const common = ["TOO_LARGE", "BUSY", "CLOSED", "NATIVE_FAILURE"];
    const codes = operation === "registerFullReads" ? [...common, "INVALID_SCOPE", "FOREIGN_SCOPE", "INVALID_REFERENCE", "DUPLICATE_REFERENCE", "WRONG_KIND"]
      : operation === "finish" ? common
      : [...common, "INVALID_CITATION", "UNKNOWN_CITATION", "WRONG_KIND", "DUPLICATE_CITATION", ...(operation === "preflight" ? ["INVALID_REQUEST", "INCOMPATIBLE_WIRE"] : ["INVALID_JSON", "INVALID_DRAFT", "INVALID_CLASSIFICATION"])];
    return validateRecordingError(parsed, codes);
  }
  if (operation === "registerFullReads" || operation === "preflight") {
    plainData(parsed, ["wireVersion", "status"]); if (r.status !== "ok") invalid(); return { wireVersion: 1, status: "ok" };
  }
  if (operation === "submit") {
    if (r.status === "complete") {
      plainData(parsed, ["wireVersion", "status", "additions", "changes"]);
      for (const n of [r.additions, r.changes]) if (!Number.isInteger(n) || (n as number) < 0 || (n as number) > 64) invalid();
      return { wireVersion: 1, status: "complete", additions: r.additions as number, changes: r.changes as number };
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
  plainData(parsed, ["wireVersion", "status", "scope", "stage", "additions", "changes"]);
  if (!captured) invalid();
  const returnedScope = scope(r.scope, true);
  if (!same(returnedScope, captured.scope) || r.stage !== captured.stage) invalid();
  const context = captured;
  function reference(input: unknown): FullReadReference {
    const ref = fullRead(input, true);
    const prior = context.references.find(p => p.id === ref.id);
    if (!prior || !same(prior, ref) || !same(ref.scope, context.scope) || ref.recordKind !== (context.stage === "observation_maintenance" ? "observation" : "reflection")) invalid();
    return Object.freeze({ ...ref, scope: policyScope(ref.scope) });
  }
  const { additions, changes } = validateMaintenanceDraft({ additions: r.additions, changes: r.changes }, reference);
  return Object.freeze({ wireVersion: 1, status: "draft", scope: policyScope(returnedScope), stage: captured.stage, additions: Object.freeze(additions), changes: Object.freeze(changes) });
}
/** Shared bounded structural draft language. Only invocation-specific reference resolution varies. */
export function validateMaintenanceDraft<R extends { readonly id: string; readonly state: FullReadReference["state"] }>(r: { additions: unknown; changes: unknown }, reference: (input: unknown) => R) {
  const keys = new Set<string>(); let bytes = 0;
  const additions = array(r.additions, 64).map(input => {
    const a = plainData(input, ["localKey", "text", "importance", "proposedClassification", "parents"]);
    const localKey = id(a.localKey); if (keys.has(localKey)) invalid(); keys.add(localKey);
    const addedText = text(a.text, 64 * 1024); bytes += Buffer.byteLength(addedText);
    if (bytes > 64 * 1024 || !["critical", "high", "medium", "low"].includes(a.importance as string)) invalid();
    const parents = array(a.parents, 128).map(reference);
    if (parents.length < 2 || new Set(parents.map(p => p.id)).size !== parents.length) invalid();
    return Object.freeze({ localKey, text: addedText, importance: a.importance as DraftFields["importance"], proposedClassification: classification(a.proposedClassification), parents: Object.freeze(parents) });
  });
  const targets = new Set<string>();
  const changes = array(r.changes, 64).map((input): MaintenanceChangeFor<R> => {
    const c = plainData(input, ["target", "action"]); const target = reference(c.target);
    if (targets.has(target.id)) invalid(); targets.add(target.id);
    const a = plainData(c.action, ["action", "rationale", "reason", "replacements"], ["reason", "replacements"]);
    const rationale = text(a.rationale, 4096);
    if (a.action === "restore") {
      plainData(c.action, ["action", "rationale"]); if (target.state === "active") invalid();
      return Object.freeze({ target, action: Object.freeze({ action: "restore", rationale }) });
    }
    plainData(c.action, ["action", "rationale", "reason", "replacements"]);
    if (a.action !== "remove" || target.state !== "active" || !["duplicate", "superseded", "low_value"].includes(a.reason as string)) invalid();
    const seen = new Set<string>();
    const replacements = array(a.replacements, 128).map((input): MaintenanceReplacementFor<R> => {
      const p = plainData(input, ["kind", "reference", "localKey"], ["reference", "localKey"]);
      let replacement: MaintenanceReplacementFor<R>; let key: string;
      if (p.kind === "existing") {
        plainData(input, ["kind", "reference"]); const ref = reference(p.reference); if (ref.id === target.id) invalid();
        replacement = Object.freeze({ kind: "existing", reference: ref }); key = `existing:${ref.id}`;
      } else {
        plainData(input, ["kind", "localKey"]); const localKey = id(p.localKey);
        if (p.kind !== "addition" || !keys.has(localKey)) invalid();
        replacement = Object.freeze({ kind: "addition", localKey }); key = `addition:${localKey}`;
      }
      if (seen.has(key)) invalid(); seen.add(key); return replacement;
    });
    if (a.reason !== "low_value" && !replacements.length) invalid();
    return Object.freeze({ target, action: Object.freeze({ action: "remove", reason: a.reason as "duplicate" | "superseded" | "low_value", rationale, replacements: Object.freeze(replacements) }) });
  });
  return { additions: Object.freeze(additions), changes: Object.freeze(changes) };
}
