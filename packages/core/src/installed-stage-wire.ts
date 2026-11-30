// Installed checkpoint transport. No authorization, registration or source ordering in JS.
import { acceptedReceiptSource } from "./accepted-receipts-wire.ts";
import type { AcceptedReceiptSource } from "./accepted-receipts-wire.ts";
import { captureTerminalCommand, terminalRequestFields, validateTerminalReply } from "./terminal-source-wire.ts";
import type { TerminalSourceHeader, BoundTerminalSource } from "./terminal-source-wire.ts";
import { ownerSnapshot } from "./owner-memory-wire.ts";
import type { OwnerActiveMemorySnapshot } from "./owner-memory-wire.ts";
import { createHash } from "node:crypto";
import { admissionDescriptor, counter, id, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import { array, classification, invalid, same, source, timestamp } from "./recording-wire.ts";
import type { RecorderSource } from "./recording-wire.ts";
import { memoryRecord, memoryRecords, coreRecord, coreRecordPayload, coreClassification, coreSource, sourceDecimals } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import { binding, bounded, compareCreation, coreBinding, coreTarget, digest, revision, stageProgress, verifyMessage } from "./stage-store-wire.ts";
import type { AcceptedSourceBinding, CreationCoordinate, ObserverInput, StageProgress, StageCommitResult } from "./stage-store-wire.ts";
import { memoryOwner, memoryOwnerBinding } from "./installed-intake-wire.ts";
import type { MemoryOwner, MemoryOwnerBinding, InstalledOwnerRequest } from "./installed-intake-wire.ts";
import { captureHistoricalCommand, historicalDescriptor, historicalObserverInput, historicalRecordSource, validateHistoricalReply, coreDescriptor, historicalCoreJson, numeric } from "./historical-store-wire.ts";
import type { HistoricalDescriptor, HistoricalDescriptorRequest, HistoricalDispositionsRequest, HistoricalObserverInput, HistoricalStageProgress, HistoricalCommitResult } from "./historical-store-wire.ts";
import type { HistoricalFragmentInput } from "./historical-fragment-wire.ts";
import { coreScope, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";
import type { Classification } from "./policy/types.ts";
export interface InstalledHistoricalDisposition { readonly ordinal: string; readonly disposition: { readonly kind: "examined" } | { readonly kind: "excluded"; readonly reason: "generated_summary" | "runtime_bookkeeping" | "before_lookback" } }
export interface InstalledHistoricalProgressRequest extends HistoricalDescriptorRequest { expected: MemoryOwnerBinding }
export interface InstalledHistoricalDispositionsRequest extends HistoricalDispositionsRequest { expected: MemoryOwnerBinding }
export interface CommitInstalledHistoricalObserverRequest extends InstalledOwnerRequest { batchId: string; input: HistoricalObserverInput; dispositions: readonly InstalledHistoricalDisposition[]; records: readonly MemoryRecord[] }
export interface CommitInstalledHistoricalObserverFragmentRequest extends InstalledOwnerRequest { batchId: string; input: HistoricalFragmentInput; records: readonly MemoryRecord[] }
export interface PrepareInstalledObserverRequest extends InstalledOwnerRequest { maxBytes: number }
/** Protected metadata, not a permission or model-disclosure token. */
export interface InstalledObserverBinding {
  readonly owner: MemoryOwnerBinding; readonly scope: RuntimeScope; readonly processingStart: string;
  readonly expectedStageRevision: string; readonly afterRevision: string; readonly capturedRevision: string;
  readonly target: AdmissionDescriptor; readonly captureFormat: "delivered-messages-json-v1";
}
export type InstalledObserverSelection = { readonly status: "pending_history" | "pending_reflector" | "unsupported_pending_delivery" | "drained" } | { readonly status: "ready"; readonly binding: InstalledObserverBinding };
export interface PrepareInstalledObserverBoundRequest extends ScopedStoreRequest { binding: InstalledObserverBinding; maxBytes: number }
export interface CommitInstalledObserverRequest extends InstalledOwnerRequest { batchId: string; input: ObserverInput; records: readonly MemoryRecord[] }
export type InstalledObserverPreparation = { readonly status: "pending_history" | "pending_reflector" | "unsupported_pending_delivery" | "drained" } | { readonly status: "ready"; readonly input: ObserverInput };
export type TerminalOrigin = { readonly kind: "accepted"; readonly delivery: AcceptedSourceBinding } | { readonly kind: "historical_event"; readonly importId: string; readonly snapshotDigest: string; readonly ordinal: string } | { readonly kind: "historical_fragment"; readonly importId: string; readonly snapshotDigest: string; readonly ordinal: string; readonly manifestDigest: string; readonly fragmentIndex: string };
export interface TerminalSourceReference { readonly scope: RuntimeScope; readonly source: RecorderSource; readonly origin: TerminalOrigin }
export type OwnerRecordEdge = { readonly kind: "terminal"; readonly reference: TerminalSourceReference } | { readonly kind: "memory"; readonly id: string; readonly recordKind: "observation" | "reflection"; readonly createdRevision: string; readonly appendOrdinal: string };
export interface OwnerRecordHeader { readonly owner: MemoryOwner; readonly birthWindow: string; readonly createdAtMs: string; readonly id: string; readonly kind: "observation" | "reflection"; readonly createdRevision: string; readonly appendOrdinal: string; readonly admittedClassification: Classification; readonly payloadDigest: string; readonly lineage: readonly OwnerRecordEdge[]; readonly integrityDigest: string }
export interface OwnerReflectorPage { readonly binding: MemoryOwnerBinding; readonly expectedRevision: string; readonly after: CreationCoordinate | null; readonly upperGraphRevision: string; readonly sourceCut: { readonly descriptor: HistoricalDescriptor; readonly observerRevision: string } | null; readonly limit: number; readonly maxBytes: number; readonly headers: readonly OwnerRecordHeader[]; readonly frontier: { readonly kind: "end_of_cut" | "page_limit" } | { readonly kind: "blocked"; readonly at: CreationCoordinate } }
export interface OwnerReflectorCommitResult { readonly reflectorRevision: string; readonly graphRevision: string; readonly after: CreationCoordinate; readonly recordIds: readonly string[] }
export interface OwnerReflectorProgress { readonly revision: string; readonly after: CreationCoordinate | null; readonly lastBatchId: string | null; readonly lastBatchDigest: string | null; readonly lastResult: OwnerReflectorCommitResult | null }
export interface PrepareOwnerReflectorRequest extends InstalledOwnerRequest { limit: number; maxBytes: number }
export interface CommitOwnerReflectorRequest extends ScopedStoreRequest { batchId: string; input: OwnerReflectorPage; records: readonly MemoryRecord[] }
export interface ReadOwnerRecordHeaderRequest extends ScopedStoreRequest { owner: MemoryOwner; recordId: string; upperRevision: string; maxBytes: number }
export interface OwnerRecordLookup { readonly upperRevision: string; readonly header: OwnerRecordHeader | null }
export interface ReadOwnerRecordBoundRequest extends ScopedStoreRequest { header: OwnerRecordHeader; upperRevision: string; maxBytes: number }
export interface BoundOwnerRecord { readonly header: OwnerRecordHeader; readonly record: MemoryRecord }
export const INSTALLED_STAGE_OPERATIONS = ["read_accepted_receipts", "read_owner_record_header", "read_terminal_source_header", "read_terminal_source_bound", "read_owner_active_memory_snapshot", "read_installed_historical_observer_progress", "read_installed_historical_dispositions", "commit_installed_historical_observer", "commit_installed_historical_observer_fragment", "read_installed_observer_progress", "select_installed_observer", "prepare_installed_observer_bound", "prepare_installed_observer", "commit_installed_observer", "read_owner_reflector_progress", "prepare_owner_reflector", "commit_owner_reflector", "read_owner_record_bound"] as const;
export type InstalledStageOperation = typeof INSTALLED_STAGE_OPERATIONS[number];
export type InstalledStageReply = AcceptedReceiptSource | HistoricalStageProgress | HistoricalCommitResult | readonly InstalledHistoricalDisposition[] | StageProgress | StageCommitResult | InstalledObserverPreparation | InstalledObserverSelection | ObserverInput | OwnerReflectorProgress | OwnerReflectorPage | OwnerReflectorCommitResult | BoundOwnerRecord | OwnerRecordLookup | TerminalSourceHeader | BoundTerminalSource | OwnerActiveMemorySnapshot | null;
type Data = Record<string, unknown>;
const PAGE = 2 * 1024 * 1024;
function equal(a: unknown, b: unknown): void { if (!same(a, b)) invalid(); }
function coordinate(v: unknown): CreationCoordinate { const c = plainData(v, ["revision", "ordinal"]); return Object.freeze({ revision: revision(c.revision, true), ordinal: counter(c.ordinal, "63") }); }
function kind(v: unknown): "observation" | "reflection" { if (v !== "observation" && v !== "reflection") invalid(); return v; }
const owner = memoryOwner;
function disposition(v: unknown): InstalledHistoricalDisposition {
  const r = plainData(v, ["ordinal", "disposition"]), d = plainData(r.disposition, ["kind", "reason"], ["reason"]), ordinal = counter(r.ordinal, "99999");
  if (d.kind === "examined") { plainData(d, ["kind"]); return Object.freeze({ ordinal, disposition: Object.freeze({ kind: "examined" }) }); }
  plainData(d, ["kind", "reason"]); if (d.kind !== "excluded" || (d.reason !== "before_lookback" && d.reason !== "generated_summary" && d.reason !== "runtime_bookkeeping")) invalid();
  return Object.freeze({ ordinal, disposition: Object.freeze({ kind: "excluded", reason: d.reason }) });
}
function edge(v: unknown, s: MemoryOwner): OwnerRecordEdge {
  const e = plainData(v, ["kind", "reference", "id", "recordKind", "createdRevision", "appendOrdinal"], ["reference", "id", "recordKind", "createdRevision", "appendOrdinal"]);
  if (e.kind === "memory") { plainData(e, ["kind", "id", "recordKind", "createdRevision", "appendOrdinal"]); return Object.freeze({ kind: "memory", id: id(e.id), recordKind: kind(e.recordKind), createdRevision: revision(e.createdRevision, true), appendOrdinal: counter(e.appendOrdinal, "63") }); }
  plainData(e, ["kind", "reference"]); if (e.kind !== "terminal") invalid();
  const r = plainData(e.reference, ["scope", "source", "origin"]), scope = Object.freeze(runtimeScope(r.scope));
  for (const k of scopeKeys) if (k !== "nativeGeneration" && scope[k] !== s[k]) invalid();
  const src = source(r.source), o = plainData(r.origin, ["kind", "delivery", "importId", "snapshotDigest", "ordinal", "manifestDigest", "fragmentIndex"], ["delivery", "importId", "snapshotDigest", "ordinal", "manifestDigest", "fragmentIndex"]);
  let origin: TerminalOrigin;
  if (o.kind === "accepted") { plainData(o, ["kind", "delivery"]); const delivery = binding(o.delivery); equal(delivery.source, src); origin = { kind: "accepted", delivery }; }
  else {
    if (o.kind !== "historical_event" && o.kind !== "historical_fragment") invalid();
    const fragment = o.kind === "historical_fragment"; plainData(o, ["kind", "importId", "snapshotDigest", "ordinal", ...(fragment ? ["manifestDigest", "fragmentIndex"] : [])]);
    if (scope.nativeGeneration !== null) invalid(); historicalRecordSource(src);
    if (fragment !== src.entryId.startsWith("historical-fragment:")) invalid();
    const base = { importId: id(o.importId), snapshotDigest: digest(o.snapshotDigest), ordinal: counter(o.ordinal, "99999") };
    origin = fragment ? { kind: "historical_fragment", ...base, manifestDigest: digest(o.manifestDigest), fragmentIndex: counter(o.fragmentIndex, "1023") } : { kind: "historical_event", ...base };
  }
  return Object.freeze({ kind: "terminal", reference: Object.freeze({ scope, source: src, origin: Object.freeze(origin) }) });
}
export function ownerHeader(v: unknown, s: MemoryOwner): OwnerRecordHeader {
  const h = plainData(v, ["owner", "birthWindow", "createdAtMs", "id", "kind", "createdRevision", "appendOrdinal", "admittedClassification", "payloadDigest", "lineage", "integrityDigest"]);
  const t = timestamp({ kind: "unix_millis", value: h.createdAtMs }); if (t.kind !== "unix_millis") invalid();
  if (typeof h.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(h.payloadDigest)) invalid();
  const r = Object.freeze({ owner: owner(h.owner, s), birthWindow: revision(h.birthWindow, true), createdAtMs: t.value, id: id(h.id), kind: kind(h.kind), createdRevision: revision(h.createdRevision, true), appendOrdinal: counter(h.appendOrdinal, "63"), admittedClassification: classification(h.admittedClassification), payloadDigest: h.payloadDigest, lineage: Object.freeze(array(h.lineage, 4096).map(v => edge(v, s))), integrityDigest: digest(h.integrityDigest) });
  const unsigned = coreHeader(r); unsigned.integrity_digest = "";
  const encoded = historicalCoreJson(unsigned);
  if (Buffer.byteLength(encoded) > 1024 * 1024 || createHash("sha256").update("om-owner-record-integrity-v1\0").update(encoded).digest("hex") !== r.integrityDigest) invalid();
  return r;
}
export function coreOwner(o: MemoryOwner) { return { host_namespace: o.hostNamespace, persistence_domain: o.persistenceDomain, agent_id: o.agentId, native_store_id: o.nativeStoreId, session_key: o.sessionKey, session_id: o.sessionId, lineage_id: o.lineageId, plugin_scope_epoch: o.pluginScopeEpoch }; }
export function terminalSourceReference(v: unknown, s: RuntimeScope): TerminalSourceReference {
  const e = edge({ kind: "terminal", reference: v }, s); if (e.kind !== "terminal") invalid();
  equal(e.reference.scope, s);
  if (e.reference.source.parentEntryId !== null || e.reference.source.sequence !== null) invalid();
  if (Buffer.byteLength(historicalCoreJson(coreTerminalSourceReference(e.reference))) > 128 * 1024) invalid();
  return e.reference;
}
function coreEdge(e: OwnerRecordEdge): unknown {
  if (e.kind === "memory") return { kind: e.kind, id: e.id, record_kind: e.recordKind === "observation" ? "Observation" : "Reflection", created_revision: numeric(e.createdRevision), append_ordinal: numeric(e.appendOrdinal) };
  return { kind: e.kind, reference: coreTerminalSourceReference(e.reference) };
}
export function coreTerminalSourceReference(r: TerminalSourceReference) {
  const o = r.origin;
  const origin = o.kind === "accepted" ? { kind: o.kind, delivery: { ...(coreBinding(o.delivery).origin), captured_revision: numeric(o.delivery.origin.capturedRevision), message_index: numeric(o.delivery.origin.messageIndex) } } : { kind: o.kind, import_id: o.importId, snapshot_digest: o.snapshotDigest, ordinal: numeric(o.ordinal), ...(o.kind === "historical_fragment" ? { manifest_digest: o.manifestDigest, fragment_index: numeric(o.fragmentIndex) } : {}) };
  return { scope: coreScope(r.scope), source: coreSource(r.source), origin };
}
export function coreOwnerHeader(h: OwnerRecordHeader) { return { owner: coreOwner(h.owner), birth_window: numeric(h.birthWindow), created_at_ms: numeric(h.createdAtMs), id: h.id, kind: h.kind === "observation" ? "Observation" : "Reflection", created_revision: numeric(h.createdRevision), append_ordinal: numeric(h.appendOrdinal), admitted_classification: coreClassification(h.admittedClassification), payload_digest: h.payloadDigest, lineage: h.lineage.map(coreEdge), integrity_digest: h.integrityDigest }; }
const header = ownerHeader, coreHeader = coreOwnerHeader;
function coreCoordinate(c: CreationCoordinate | null): unknown { return c === null ? null : { revision: numeric(c.revision), ordinal: numeric(c.ordinal) }; }
export function captureOwnerReflectorPage(v: unknown, s: MemoryOwner): OwnerReflectorPage {
  const p = plainData(v, ["binding", "expectedRevision", "after", "upperGraphRevision", "sourceCut", "limit", "maxBytes", "headers", "frontier"]), b = memoryOwnerBinding(p.binding, s), expectedRevision = revision(p.expectedRevision), after = p.after === null ? null : coordinate(p.after), upperGraphRevision = revision(p.upperGraphRevision), limit = bounded(p.limit, 64), maxBytes = bounded(p.maxBytes, PAGE);
  if ((expectedRevision === "0") !== (after === null) || (after !== null && BigInt(after.revision) > BigInt(upperGraphRevision))) invalid();
  const ct = p.sourceCut === null ? null : plainData(p.sourceCut, ["descriptor", "observerRevision"]);
  let sourceCut: OwnerReflectorPage["sourceCut"] = null;
  if (ct !== null) {
    const claimed = plainData(ct.descriptor,["scope","importId","sourceFormat","snapshotDigest","expectedEventCount","expectedEncodedBytes"]);
    const capturedScope = runtimeScope(claimed.scope);
    if (capturedScope.nativeGeneration !== null) invalid();
    for (const k of scopeKeys) if (k !== "nativeGeneration" && capturedScope[k] !== s[k]) invalid();
    sourceCut = Object.freeze({ descriptor:historicalDescriptor(ct.descriptor,capturedScope),observerRevision:revision(ct.observerRevision) });
  }
  let previous = after, headerBytes = 0; const ids = new Set<string>();
  const headers = Object.freeze(array(p.headers, limit).map(v => { const h = header(v, s), c = { revision: h.createdRevision, ordinal: h.appendOrdinal };
    headerBytes += Buffer.byteLength(historicalCoreJson(coreHeader(h))); if (headerBytes > maxBytes) invalid();
    if (h.birthWindow !== b.activeWindow || h.kind !== "observation" || ids.has(h.id) || BigInt(h.createdRevision) > BigInt(upperGraphRevision) || (previous !== null && compareCreation(previous, c) >= 0)) invalid(); previous = c; ids.add(h.id); return h; }));
  const f = plainData(p.frontier, ["kind", "at"], ["at"]);
  let frontier: OwnerReflectorPage["frontier"];
  if (f.kind === "blocked") { plainData(f, ["kind", "at"]); const at = coordinate(f.at); if (BigInt(at.revision) > BigInt(upperGraphRevision) || (previous !== null && compareCreation(previous, at) >= 0)) invalid(); frontier = Object.freeze({ kind: "blocked", at }); }
  else { plainData(f, ["kind"]); if (f.kind !== "end_of_cut" && f.kind !== "page_limit") invalid(); frontier = Object.freeze({ kind: f.kind }); }
  const r = Object.freeze({ binding: b, expectedRevision, after, upperGraphRevision, sourceCut, limit, maxBytes, headers, frontier });
  if (Buffer.byteLength(historicalCoreJson(coreOwnerReflectorPage(r))) > maxBytes) invalid(); return r;
}
const page = captureOwnerReflectorPage;
export function coreOwnerReflectorPage(p: OwnerReflectorPage) {
  return { binding:{owner:coreOwner(p.binding.owner),active_window:numeric(p.binding.activeWindow)},
    expected_revision:numeric(p.expectedRevision),after:coreCoordinate(p.after),upper_graph_revision:numeric(p.upperGraphRevision),
    source_cut:p.sourceCut === null ? null : {descriptor:coreDescriptor(p.sourceCut.descriptor),observer_revision:numeric(p.sourceCut.observerRevision)},
    limit:p.limit,max_bytes:p.maxBytes,headers:p.headers.map(coreHeader),
    frontier:p.frontier.kind === "blocked" ? {kind:"blocked",at:coreCoordinate(p.frontier.at)} : p.frontier };
}
function observerBinding(v: unknown, s: RuntimeScope): InstalledObserverBinding {
  const b = plainData(v, ["owner", "scope", "processingStart", "expectedStageRevision", "afterRevision", "capturedRevision", "target", "captureFormat"]);
  const scope = Object.freeze(runtimeScope(b.scope)); equal(scope, s);
  const owner = memoryOwnerBinding(b.owner, scope), processingStart = revision(b.processingStart), expectedStageRevision = revision(b.expectedStageRevision), afterRevision = revision(b.afterRevision), capturedRevision = revision(b.capturedRevision, true);
  if (owner.activeWindow !== "1" || processingStart !== "0" || expectedStageRevision === "9223372036854775807" || (expectedStageRevision === "0") !== (afterRevision === "0") || capturedRevision === afterRevision || b.captureFormat !== "delivered-messages-json-v1") invalid();
  const target = admissionDescriptor(b.target, scope as unknown as Data);
  if (Buffer.byteLength(JSON.stringify(target)) > 32768) invalid();
  Object.freeze(target.owner); Object.freeze(target.admission.anchor); Object.freeze(target.admission); Object.freeze(target.terminal); Object.freeze(target.deliveredMessagesDigest); Object.freeze(target);
  return Object.freeze({ owner, scope, processingStart, expectedStageRevision, afterRevision, capturedRevision, target, captureFormat: b.captureFormat });
}
/** Installed positions use the ordered ordinal, not captured arrival revision. */
function observer(v: unknown, s: RuntimeScope): ObserverInput {
  const o = plainData(v, ["scope", "processingStart", "expectedStageRevision", "afterRevision", "capturedRevision", "target", "messages", "maxBytes"]), scope = Object.freeze(runtimeScope(o.scope));
  for (const k of scopeKeys) if (scope[k] !== s[k]) invalid();
  const processingStart = revision(o.processingStart), expectedStageRevision = revision(o.expectedStageRevision), afterRevision = revision(o.afterRevision), capturedRevision = revision(o.capturedRevision, true), maxBytes = bounded(o.maxBytes, 8 * 1024 * 1024);
  if (processingStart !== "0" || (expectedStageRevision === "0") !== (afterRevision === "0") || capturedRevision === afterRevision) invalid();
  const target = admissionDescriptor(o.target, scope as unknown as Data); if (Buffer.byteLength(JSON.stringify(target)) > 32768) invalid();
  let rawBytes = 0;
  const messages = Object.freeze(array(o.messages, 4096).map((v, i) => { const m = plainData(v, ["rawJson", "binding", "position"]), rawJson = text(m.rawJson, 4 * 1024 * 1024), b = binding(m.binding), p = plainData(m.position, ["segment", "item", "message", "fragment"]); rawBytes += Buffer.byteLength(rawJson);
    if (p.segment !== "1" || p.item !== (BigInt(expectedStageRevision) + 1n).toString() || p.message !== String(i) || p.fragment !== "0" || b.origin.advancementId !== target.advancementId || b.origin.capturedRevision !== capturedRevision || b.origin.messageIndex !== String(i) || !rawJson.startsWith("{") || !rawJson.endsWith("}")) invalid();
    verifyMessage(scope, rawJson, b); return Object.freeze({ rawJson, binding: b, position: Object.freeze({ segment: "1", item: p.item as string, message: String(i), fragment: "0" }) }); }));
  if (!messages.length || rawBytes > 4 * 1024 * 1024 || expectedStageRevision === "9223372036854775807") invalid();
  const core = { scope: coreScope(scope), processing_start: processingStart, expected_stage_revision: expectedStageRevision, after_revision: afterRevision, captured_revision: capturedRevision, target: coreTarget(target), messages: messages.map(m => ({ raw_json: m.rawJson, binding: coreBinding(m.binding), position: m.position })), max_bytes: maxBytes };
  const decimals = 4 + [target.admission.anchor, target.terminal].reduce((n, a) => n + Number(a.sequence !== null) + Number(a.messagePosition !== null), 0) + messages.reduce((n, m) => n + 6 + sourceDecimals(m.binding.source), 0);
  if (Buffer.byteLength(JSON.stringify(core)) - 2 * decimals > maxBytes) invalid();
  return Object.freeze({ scope, processingStart, expectedStageRevision, afterRevision, capturedRevision, target, messages, maxBytes });
}
function reflectorResult(v: unknown): OwnerReflectorCommitResult {
  const r = plainData(v, ["reflectorRevision", "graphRevision", "after", "recordIds"]), recordIds = Object.freeze(array(r.recordIds, 64).map(id)), after = coordinate(r.after), graphRevision = revision(r.graphRevision, true), reflectorRevision = revision(r.reflectorRevision, true);
  if (new Set(recordIds).size !== recordIds.length || BigInt(after.revision) > BigInt(graphRevision)) invalid();
  return Object.freeze({ reflectorRevision, graphRevision, after, recordIds });
}
export function captureOwnerBody(v: unknown, expected: OwnerRecordHeader, maxBytes = PAGE): BoundOwnerRecord {
  const b = plainData(v, ["header", "record"]), h = ownerHeader(b.header, expected.owner), r = memoryRecord(b.record);
  equal(h, expected);
  if (r.id !== h.id || (r.derivation.kind !== h.kind && r.derivation.kind !== `consolidated_${h.kind}`)) invalid();
  equal(r.metadata.admittedClassification, h.admittedClassification);
  const d = r.derivation;
  if (d.kind === "observation") equal(d.sources, h.lineage.map(e => { if (e.kind !== "terminal") invalid(); return e.reference.source; }));
  else {
    const ids = d.kind === "consolidated_reflection" ? d.reflectionIds : d.observationIds;
    const kind = d.kind === "consolidated_reflection" ? "reflection" : "observation";
    equal(ids, h.lineage.map(e => { if (e.kind !== "memory" || e.recordKind !== kind) invalid(); return e.id; }));
  }
  const payload = coreRecordPayload(r);
  if (`om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(payload).digest("hex")}` !== h.payloadDigest || Buffer.byteLength(historicalCoreJson({ header: coreOwnerHeader(h), record: coreRecord(r) })) > maxBytes) invalid();
  return Object.freeze({ header: h, record: r });
}
export function installedStageRequestFields(op: InstalledStageOperation): readonly string[] {
  switch (op) {
    case "read_terminal_source_header": case "read_terminal_source_bound": return terminalRequestFields(op);
    case "read_owner_record_header": return ["owner", "recordId", "upperRevision", "maxBytes"];
    case "read_installed_historical_observer_progress": return ["expected", "descriptor"];
    case "read_installed_historical_dispositions": return ["expected", "descriptor", "startOrdinal", "limit"];
    case "commit_installed_historical_observer": return ["expected", "batchId", "input", "dispositions", "records"];
    case "commit_installed_historical_observer_fragment": case "commit_installed_observer": return ["expected", "batchId", "input", "records"];
    case "read_accepted_receipts": case "prepare_installed_observer": return ["expected", "maxBytes"];
    case "prepare_installed_observer_bound": return ["binding", "maxBytes"];
    case "prepare_owner_reflector": return ["expected", "limit", "maxBytes"];
    case "commit_owner_reflector": return ["batchId", "input", "records"];
    case "read_owner_active_memory_snapshot": return ["owner", "window", "upperRevision"];
    case "read_owner_record_bound": return ["header", "upperRevision", "maxBytes"];
    default: return ["expected"];
  }
}
export function captureInstalledStageCommand(op: InstalledStageOperation, r: Data, s: RuntimeScope): Data {
  if (op === "read_terminal_source_header" || op === "read_terminal_source_bound") return captureTerminalCommand(op, r, s);
  if (op === "read_owner_record_header") return { owner: memoryOwner(r.owner, s), recordId: id(r.recordId), upperRevision: revision(r.upperRevision), maxBytes: bounded(r.maxBytes, 1024 * 1024) };
  if (op === "read_owner_active_memory_snapshot") return { owner: memoryOwner(r.owner, s), window: revision(r.window, true), upperRevision: r.upperRevision === null ? null : revision(r.upperRevision) };
  if (op === "read_owner_record_bound") { const h = header(r.header, s), upperRevision = revision(r.upperRevision); if (BigInt(h.createdRevision) > BigInt(upperRevision)) invalid(); return { header: h, upperRevision, maxBytes: bounded(r.maxBytes, PAGE) }; }
  if (op === "commit_owner_reflector") {
    const input = page(r.input, s), records = memoryRecords(r.records); if (!input.headers.length) invalid();
    for (const r of records) if (r.derivation.kind !== "reflection" || r.derivation.observationIds.some(id => !input.headers.some(h => h.id === id))) invalid();
    return { batchId: id(r.batchId), input, records };
  }
  if (op === "prepare_installed_observer_bound") return { binding: observerBinding(r.binding, s), maxBytes: bounded(r.maxBytes, 8 * 1024 * 1024) };
  const expected = memoryOwnerBinding(r.expected, s);
  if ((op === "select_installed_observer" || op === "read_accepted_receipts") && expected.activeWindow !== "1") invalid();
  if (op === "read_accepted_receipts") return { expected, maxBytes: bounded(r.maxBytes, 1024 * 1024) };
  if (op === "prepare_installed_observer") return { expected, maxBytes: bounded(r.maxBytes, 8 * 1024 * 1024) };
  if (op === "prepare_owner_reflector") return { expected, limit: bounded(r.limit, 64), maxBytes: bounded(r.maxBytes, PAGE) };
  if (op === "commit_installed_observer") {
    const input = observer(r.input, s), records = memoryRecords(r.records);
    for (const r of records) { if (r.derivation.kind !== "observation") invalid(); for (const src of r.derivation.sources) if (!input.messages.some(m => same(m.binding.source, src))) invalid(); }
    return { expected, batchId: id(r.batchId), input, records };
  }
  if (op === "commit_installed_historical_observer_fragment") return { expected, ...captureHistoricalCommand("commit_historical_observer_fragment", r, s) };
  if (op === "commit_installed_historical_observer") {
    const input = historicalObserverInput(r.input, s), dispositions = Object.freeze(array(r.dispositions, 16).map(disposition)), records = memoryRecords(r.records);
    if (dispositions.length !== input.entries.length) invalid(); dispositions.forEach((d, i) => { if (d.ordinal !== input.entries[i].ordinal) invalid(); });
    for (const r of records) { if (r.derivation.kind !== "observation") invalid(); for (const src of r.derivation.sources) { const i = input.entries.findIndex(e => same(e.source, src)); if (i < 0 || dispositions[i].disposition.kind !== "examined") invalid(); } }
    return { expected, batchId: id(r.batchId), input, dispositions, records };
  }
  if (op === "read_installed_historical_observer_progress") return { expected, descriptor: historicalDescriptor(r.descriptor, s) };
  if (op === "read_installed_historical_dispositions") return { expected, ...captureHistoricalCommand("read_historical_dispositions", r, s) };
  return { expected };
}
export function validateInstalledStageReply(op: InstalledStageOperation, v: unknown, c: Data, s: RuntimeScope): InstalledStageReply {
  if (op === "read_terminal_source_header" || op === "read_terminal_source_bound") return validateTerminalReply(op, v, c, s);
  if (op === "read_owner_record_header") {
    const r = plainData(v, ["upperRevision", "header"]), upperRevision = revision(r.upperRevision);
    equal(upperRevision, c.upperRevision);
    const h = r.header === null ? null : header(r.header, c.owner as MemoryOwner);
    if (h !== null && (h.id !== c.recordId || BigInt(h.createdRevision) > BigInt(upperRevision))) invalid();
    const result = Object.freeze({ upperRevision, header: h });
    if (Buffer.byteLength(historicalCoreJson({ upper_revision: numeric(upperRevision), header: h === null ? null : coreHeader(h) })) > (c.maxBytes as number)) invalid();
    return result;
  }
  if (op === "read_owner_active_memory_snapshot") { const result = ownerSnapshot(v, c.owner as MemoryOwner); if (result.window !== c.window || (c.upperRevision !== null && result.cut !== c.upperRevision)) invalid(); return result; }
  if (op === "read_installed_historical_observer_progress") return validateHistoricalReply("read_historical_stage_progress", v, { ...c, stage: "observer" }, s) as HistoricalStageProgress;
  if (op === "commit_installed_historical_observer" || op === "commit_installed_historical_observer_fragment") return validateHistoricalReply(op === "commit_installed_historical_observer" ? "commit_historical_observer" : "commit_historical_observer_fragment", v, c, s) as HistoricalCommitResult;
  if (op === "read_installed_historical_dispositions") return Object.freeze(array(v, c.limit as number).map((v, i) => { const d = disposition(v); if (d.ordinal !== (BigInt(c.startOrdinal as string) + BigInt(i)).toString() || BigInt(d.ordinal) >= BigInt((c.descriptor as HistoricalDescriptor).expectedEventCount)) invalid(); return d; }));
  if (op === "read_accepted_receipts") {
    const result = acceptedReceiptSource(v, s);
    // Core uses numeric coordinates and snake_case keys. This conservative
    // wire bound is additional to the native whole-result byte limit.
    if (Buffer.byteLength(JSON.stringify(result)) > (c.maxBytes as number)) invalid();
    return result;
  }
  if (op === "read_installed_observer_progress") return stageProgress(v, "0", "observer");
  if (op === "select_installed_observer") {
    const r = plainData(v, ["status", "binding"], ["binding"]);
    if (r.status === "ready") {
      plainData(r, ["status", "binding"]); const binding = observerBinding(r.binding, s); equal(binding.owner, c.expected);
      return Object.freeze({ status: "ready", binding });
    }
    plainData(r, ["status"]);
    if (r.status !== "pending_history" && r.status !== "pending_reflector" && r.status !== "unsupported_pending_delivery" && r.status !== "drained") invalid();
    return Object.freeze({ status: r.status });
  }
  if (op === "prepare_installed_observer_bound") {
    const input = observer(v, s), b = c.binding as InstalledObserverBinding;
    for (const k of ["scope", "processingStart", "expectedStageRevision", "afterRevision", "capturedRevision", "target"] as const) equal(input[k], b[k]);
    if (input.maxBytes !== c.maxBytes) invalid();
    return Object.freeze({ ...input, target: b.target });
  }
  if (op === "prepare_installed_observer") { const r = plainData(v, ["status", "input"], ["input"]); if (r.status === "ready") { plainData(r, ["status", "input"]); const input = observer(r.input, s); if (input.maxBytes !== c.maxBytes) invalid(); return Object.freeze({ status: "ready", input }); } plainData(r, ["status"]); if (r.status !== "pending_history" && r.status !== "pending_reflector" && r.status !== "unsupported_pending_delivery" && r.status !== "drained") invalid(); return Object.freeze({ status: r.status }); }
  if (op === "commit_installed_observer") {
    // Receipt still uses source-local scope revision and captured provenance, not graph revision.
    const i = c.input as ObserverInput, r = plainData(v, ["stageRevision", "scopeRevision", "cursor", "recordIds"]), cur = plainData(r.cursor, ["stage", "capturedRevision"]);
    const stageRevision = revision(r.stageRevision, true), scopeRevision = revision(r.scopeRevision, true), recordIds = Object.freeze(array(r.recordIds, 64).map(id));
    if (stageRevision !== (BigInt(i.expectedStageRevision) + 1n).toString() || cur.stage !== "observer" || cur.capturedRevision !== i.capturedRevision || BigInt(scopeRevision) <= BigInt(i.capturedRevision)) invalid(); equal(recordIds, (c.records as readonly MemoryRecord[]).map(r => r.id));
    return Object.freeze({ stageRevision, scopeRevision, cursor: Object.freeze({ stage: "observer", capturedRevision: i.capturedRevision }), recordIds });
  }
  if (op === "prepare_owner_reflector") {
    const r = page(v, s), expected = c.expected as MemoryOwnerBinding;
    if (r.binding.activeWindow !== expected.activeWindow) invalid();
    for (const k of scopeKeys) if (k !== "nativeGeneration" && r.binding.owner[k] !== expected.owner[k]) invalid();
    if (r.limit !== c.limit || r.maxBytes !== c.maxBytes) invalid(); return r;
  }
  if (op === "commit_owner_reflector") { const r = reflectorResult(v), i = c.input as OwnerReflectorPage, h = i.headers[i.headers.length - 1]; if (r.reflectorRevision !== (BigInt(i.expectedRevision) + 1n).toString()) invalid(); equal(r.after, { revision: h.createdRevision, ordinal: h.appendOrdinal }); equal(r.recordIds, (c.records as readonly MemoryRecord[]).map(r => r.id)); return r; }
  if (op === "read_owner_record_bound") return v === null ? null : captureOwnerBody(v, c.header as OwnerRecordHeader, c.maxBytes as number);
  const p = plainData(v, ["revision", "after", "lastBatchId", "lastBatchDigest", "lastResult"]), rev = revision(p.revision), after = p.after === null ? null : coordinate(p.after), lastBatchId = optionalId(p.lastBatchId), lastBatchDigest = p.lastBatchDigest === null ? null : digest(p.lastBatchDigest), lastResult = p.lastResult === null ? null : reflectorResult(p.lastResult);
  if ((rev === "0") !== (after === null) || (rev === "0" ? lastBatchId !== null || lastBatchDigest !== null || lastResult !== null : lastBatchId === null || lastBatchDigest === null || lastResult === null || lastResult.reflectorRevision !== rev || !same(lastResult.after, after))) invalid();
  return Object.freeze({ revision: rev, after, lastBatchId, lastBatchDigest, lastResult });
}
