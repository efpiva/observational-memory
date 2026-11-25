// Internal installed-intake codec. Metadata is never caller authority.
import { admissionDescriptor, counter, id, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import { invalid, same } from "./recording-wire.ts";
import { historicalDescriptor, validateHistoricalReply } from "./historical-store-wire.ts";
import type { HistoricalDescriptor, HistoricalImportStatus } from "./historical-store-wire.ts";
import { scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest, CaptureRequest, CaptureSaved } from "./runtime-store-wire.ts";
export type MemoryOwner = Omit<RuntimeScope, "nativeGeneration">;
export interface MemoryOwnerBinding { readonly owner: MemoryOwner; readonly activeWindow: string }
export interface BackfillSetup { readonly setupId: string; readonly profileId: string; readonly configId: string; readonly sourceFormat: "openclaw-2026.11.5/retained-events-v1"; readonly lookbackCutoffMs: string | null }
export interface BackfillBoundary { readonly owner: MemoryOwner; readonly window: string; readonly captureScope: RuntimeScope; readonly recordedRevision: string; readonly target: AdmissionDescriptor; readonly captureFormat: "delivered-messages-json-v1"; readonly setup: BackfillSetup; readonly importId: string }
export interface BackfillPrefix { readonly endOrdinalExclusive: string; readonly boundaryEntryId: string; readonly prefixEncodedBytes: string }
export interface BackfillReadDiagnostics { readonly retainedEventCount: string; readonly retainedEncodedBytes: string }
export interface BackfillImportBinding { readonly boundary: BackfillBoundary; readonly prefix: BackfillPrefix; readonly originalRead: BackfillReadDiagnostics; readonly storage: HistoricalImportStatus }
export interface BackfillImportOutcome { readonly outcome: "stored" | "duplicate"; readonly binding: BackfillImportBinding }
export type BackfillSetupOutcome = { readonly status: "bound"; readonly boundary: BackfillBoundary; readonly proposedSetupMatches: boolean } | { readonly status: "unavailable"; readonly reason: "post_reset_window" | "prior_examination_or_results" | "unbound_duplicate" | "import_identity_collision" };
export interface BackfillCaptureOutcome { readonly capture: CaptureSaved; readonly setup: BackfillSetupOutcome }
export interface InstalledOwnerRequest extends ScopedStoreRequest { expected: MemoryOwnerBinding }
export interface InstalledCaptureRequest extends CaptureRequest { expected: MemoryOwnerBinding; setup: BackfillSetup }
export interface BindBackfillImportRequest extends InstalledOwnerRequest { boundary: BackfillBoundary; descriptor: HistoricalDescriptor; prefix: BackfillPrefix; originalRead: BackfillReadDiagnostics }
export const INSTALLED_OPERATIONS = ["read_memory_owner_binding", "capture_turn_with_backfill", "capture_turn_installed_live", "read_backfill_boundary", "bind_backfill_import", "read_backfill_import"] as const;
export type InstalledOperation = typeof INSTALLED_OPERATIONS[number];
export type InstalledReply = MemoryOwnerBinding | BackfillBoundary | BackfillImportBinding | BackfillImportOutcome | BackfillCaptureOutcome | CaptureSaved | null;
type Data = Record<string, unknown>;
const I64 = "9223372036854775807";
const rev = (v: unknown) => counter(v, I64, true);
function equal(a: unknown, b: unknown): void { if (!same(a, b)) invalid(); }
const ownerKeys = scopeKeys.filter(k => k !== "nativeGeneration");
export function memoryOwner(v: unknown, expected?: MemoryOwner): MemoryOwner {
  const o = plainData(v, ownerKeys);
  const result = Object.fromEntries(ownerKeys.map(k => [k, id(o[k])])) as unknown as MemoryOwner;
  if (Buffer.byteLength(JSON.stringify(result)) > 16384) invalid();
  if (expected) for (const k of ownerKeys) if (result[k] !== expected[k]) invalid();
  return Object.freeze(result);
}
const owner = memoryOwner;
export function memoryOwnerBinding(v: unknown, s: RuntimeScope): MemoryOwnerBinding {
  const b = plainData(v, ["owner", "activeWindow"]);
  return Object.freeze({ owner: owner(b.owner, s), activeWindow: rev(b.activeWindow) });
}
function setup(v: unknown): BackfillSetup {
  const r = plainData(v, ["setupId", "profileId", "configId", "sourceFormat", "lookbackCutoffMs"]);
  const cutoff = r.lookbackCutoffMs;
  if (cutoff !== null) {
    if (typeof cutoff !== "string" || !/^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/.test(cutoff) || cutoff.length > 20 || BigInt(cutoff) < -9223372036854775808n || BigInt(cutoff) > 9223372036854775807n) invalid();
  }
  if (r.sourceFormat !== "openclaw-2026.11.5/retained-events-v1") invalid();
  const result = Object.freeze({ setupId: id(r.setupId), profileId: id(r.profileId), configId: id(r.configId), sourceFormat: r.sourceFormat, lookbackCutoffMs: cutoff });
  if (Buffer.byteLength(JSON.stringify(result)) > 4096) invalid();
  return result;
}
export function backfillBoundary(v: unknown, s: RuntimeScope, expected: MemoryOwnerBinding): BackfillBoundary {
  const b = plainData(v, ["owner", "window", "captureScope", "recordedRevision", "target", "captureFormat", "setup", "importId"]);
  const captureScope = runtimeScope(b.captureScope), o = owner(b.owner, s);
  owner(o, captureScope); equal(o, expected.owner);
  if (b.window !== expected.activeWindow || b.captureFormat !== "delivered-messages-json-v1") invalid();
  return Object.freeze({ owner: o, window: rev(b.window), captureScope, recordedRevision: rev(b.recordedRevision), target: admissionDescriptor(b.target, captureScope as unknown as Data), captureFormat: b.captureFormat, setup: setup(b.setup), importId: id(b.importId) });
}
export function backfillPrefix(v: unknown): BackfillPrefix {
  const p = plainData(v, ["endOrdinalExclusive", "boundaryEntryId", "prefixEncodedBytes"]);
  return Object.freeze({ endOrdinalExclusive: counter(p.endOrdinalExclusive, "100000"), boundaryEntryId: text(p.boundaryEntryId, 4096), prefixEncodedBytes: counter(p.prefixEncodedBytes, "268435456") });
}
export function backfillRead(v: unknown): BackfillReadDiagnostics {
  const r = plainData(v, ["retainedEventCount", "retainedEncodedBytes"]);
  return Object.freeze({ retainedEventCount: counter(r.retainedEventCount, "100000"), retainedEncodedBytes: counter(r.retainedEncodedBytes, "268435456") });
}
function selection(b: BackfillBoundary, d: HistoricalDescriptor, p: BackfillPrefix, r: BackfillReadDiagnostics): void {
  if (d.scope.nativeGeneration !== null || d.importId !== b.importId || d.sourceFormat !== b.setup.sourceFormat || p.boundaryEntryId !== b.target.admission.anchor.entryId || p.endOrdinalExclusive !== d.expectedEventCount || p.prefixEncodedBytes !== d.expectedEncodedBytes || BigInt(r.retainedEventCount) <= BigInt(p.endOrdinalExclusive) || BigInt(r.retainedEncodedBytes) - BigInt(p.prefixEncodedBytes) < 3n * (BigInt(r.retainedEventCount) - BigInt(p.endOrdinalExclusive))) invalid();
}
function association(v: unknown, s: RuntimeScope, e: MemoryOwnerBinding): BackfillImportBinding {
  const r = plainData(v, ["boundary", "prefix", "originalRead", "storage"]), boundary = backfillBoundary(r.boundary, s, e), prefix = backfillPrefix(r.prefix), originalRead = backfillRead(r.originalRead);
  // The queried source can be accepted or historical, but storage always has null generation.
  const historicalScope = { ...s, nativeGeneration: null };
  const storage = validateHistoricalReply("read_historical_import_status", r.storage, { importId: boundary.importId }, historicalScope) as HistoricalImportStatus | null;
  if (!storage) invalid(); selection(boundary, storage.descriptor, prefix, originalRead);
  return Object.freeze({ boundary, prefix, originalRead, storage });
}
export function installedRequestFields(op: InstalledOperation): readonly string[] {
  if (op === "read_memory_owner_binding") return [];
  if (op === "capture_turn_with_backfill" || op === "capture_turn_installed_live") return ["expected", "target", "captureFormat", "messagesJson", "setup"];
  return op === "bind_backfill_import" ? ["expected", "boundary", "descriptor", "prefix", "originalRead"] : ["expected"];
}
export function captureInstalledCommand(op: InstalledOperation, r: Data, s: RuntimeScope): Data {
  if (op === "read_memory_owner_binding") return {};
  const expected = memoryOwnerBinding(r.expected, s);
  if (op === "capture_turn_with_backfill" || op === "capture_turn_installed_live") {
    if (r.captureFormat !== "delivered-messages-json-v1") invalid();
    const target = admissionDescriptor(r.target, s as unknown as Data);
    if (Buffer.byteLength(JSON.stringify(target)) > 32768) invalid();
    return { expected, target, captureFormat: r.captureFormat, messagesJson: text(r.messagesJson, 4 * 1024 * 1024), setup: setup(r.setup) };
  }
  if (op === "bind_backfill_import") {
    const boundary = backfillBoundary(r.boundary, s, expected), descriptor = historicalDescriptor(r.descriptor, s), prefix = backfillPrefix(r.prefix), originalRead = backfillRead(r.originalRead);
    selection(boundary, descriptor, prefix, originalRead);
    return { expected, boundary, descriptor, prefix, originalRead };
  }
  return { expected };
}
function saved(v: unknown, c: Data): CaptureSaved {
  const r = plainData(v, ["advancementId", "outcome", "recordedRevision"]);
  if (r.advancementId !== (c.target as AdmissionDescriptor).advancementId || (r.outcome !== "committed" && r.outcome !== "duplicate")) invalid();
  return Object.freeze({ advancementId: id(r.advancementId), outcome: r.outcome, recordedRevision: rev(r.recordedRevision) });
}
export function validateInstalledReply(op: InstalledOperation, v: unknown, c: Data, s: RuntimeScope): InstalledReply {
  if (op === "read_memory_owner_binding") return memoryOwnerBinding(v, s);
  const e = c.expected as MemoryOwnerBinding;
  if (op === "capture_turn_installed_live") return saved(v, c);
  if (op === "capture_turn_with_backfill") {
    const r = plainData(v, ["capture", "setup"]), capture = saved(r.capture, c), t = plainData(r.setup, ["status", "boundary", "proposedSetupMatches", "reason"], ["boundary", "proposedSetupMatches", "reason"]);
    if (t.status === "unavailable") {
      plainData(t, ["status", "reason"]);
      if (!["post_reset_window", "prior_examination_or_results", "unbound_duplicate", "import_identity_collision"].includes(t.reason as string)) invalid();
      return { capture, setup: { status: "unavailable", reason: t.reason as Extract<BackfillSetupOutcome, { status: "unavailable" }>["reason"] } };
    }
    plainData(t, ["status", "boundary", "proposedSetupMatches"]);
    if (t.status !== "bound" || typeof t.proposedSetupMatches !== "boolean") invalid();
    const boundary = backfillBoundary(t.boundary, s, e);
    // A prior first boundary legitimately differs from a later capture/proposal.
    if (t.proposedSetupMatches !== same(boundary.setup, c.setup)) invalid();
    // Revisions are source-local, not comparable across generations of one owner.
    if (same(boundary.captureScope, s)) {
      if (BigInt(boundary.recordedRevision) > BigInt(capture.recordedRevision)) invalid();
      if (boundary.recordedRevision === capture.recordedRevision) equal(boundary.target, c.target);
    }
    return { capture, setup: { status: "bound", boundary, proposedSetupMatches: t.proposedSetupMatches } };
  }
  if (op === "read_backfill_boundary") return v === null ? null : backfillBoundary(v, s, e);
  if (op === "read_backfill_import") return v === null ? null : association(v, s, e);
  const r = plainData(v, ["outcome", "binding"]);
  if (r.outcome !== "stored" && r.outcome !== "duplicate") invalid();
  const binding = association(r.binding, s, e);
  equal(binding.boundary, c.boundary); equal(binding.storage.descriptor, c.descriptor); equal(binding.prefix, c.prefix);
  if (r.outcome === "stored") {
    equal(binding.originalRead, c.originalRead);
    if (binding.storage.sealed || binding.storage.storedEventCount !== "0" || binding.storage.storedEncodedBytes !== "0") invalid();
  }
  return Object.freeze({ outcome: r.outcome, binding });
}
