import { createHash } from "node:crypto";
import { historicalFragmentInput, historicalFragmentPlan } from "./historical-fragment-wire.ts";
import type { HistoricalFragmentInput, HistoricalFragmentPlan } from "./historical-fragment-wire.ts";
import { counter, id, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import { array, invalid, same, source, timestamp } from "./recording-wire.ts";
import type { EvidenceTimestamp, RecorderSource, RecorderStage } from "./recording-wire.ts";
import { coreRecord, coreRecordPayload, coreSource, memoryRecord, memoryRecords } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import { bounded, digest } from "./stage-store-wire.ts";
import { coreScope, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";

/** Protected snapshot assertions and persistence checkpoints, never acceptance or worker authority. */
export interface HistoricalDescriptor {
  readonly scope: RuntimeScope; readonly importId: string; readonly sourceFormat: string;
  readonly snapshotDigest: string; readonly expectedEventCount: string; readonly expectedEncodedBytes: string;
}
export interface HistoricalOrigin { readonly kind: "historical_snapshot"; readonly acceptance: "acceptance_unknown" }
export interface HistoricalNativeMetadata { readonly entryId: string; readonly parentEntryId: string | null; readonly timestamp: EvidenceTimestamp }
export interface HistoricalInputEntry { readonly rawJson: string; readonly native: HistoricalNativeMetadata }
export interface HistoricalEntry extends HistoricalInputEntry { readonly ordinal: string; readonly source: RecorderSource; readonly origin: HistoricalOrigin }
export interface HistoricalSourceHeader { readonly ordinal: string; readonly native: HistoricalNativeMetadata; readonly source: RecorderSource; readonly origin: HistoricalOrigin; readonly encodedBytes: string }
export interface HistoricalSourceHeaderPage { readonly descriptor: HistoricalDescriptor; readonly headers: readonly HistoricalSourceHeader[]; readonly nextOrdinal: string }
export interface HistoricalEntriesBoundRequest extends HistoricalDescriptorRequest { headers: readonly HistoricalSourceHeader[]; maxBytes: number }
export interface HistoricalCoordinate { readonly stageRevision: string; readonly appendOrdinal: string }
export interface HistoricalSpan { readonly startOrdinal: string; readonly endOrdinal: string }
export type HistoricalCursor = { readonly stage: "observer"; readonly nextOrdinal: string; readonly fragment: { readonly manifestDigest: string; readonly nextFragment: string } | null } | { readonly stage: "reflector"; readonly after: HistoricalCoordinate | null };
export interface HistoricalCommitResult { readonly stageRevision: string; readonly cursor: HistoricalCursor; readonly recordIds: readonly string[] }
export interface HistoricalStageProgress { readonly stage: RecorderStage; readonly revision: string; readonly cursor: HistoricalCursor; readonly lastBatchId: string | null; readonly lastBatchDigest: string | null; readonly lastResult: HistoricalCommitResult | null }
export interface HistoricalCut { readonly observerRevision: string; readonly reflectorRevision: string; readonly reflectedAfter: HistoricalCoordinate | null }
export interface HistoricalHeader { readonly id: string; readonly kind: "observation" | "reflection"; readonly coordinate: HistoricalCoordinate; readonly span: HistoricalSpan; readonly payloadDigest: string; readonly encodedBytes: string; readonly origin: HistoricalOrigin; readonly reflected: boolean }
export interface HistoricalRecord { readonly header: HistoricalHeader; readonly record: MemoryRecord }
export interface HistoricalObserverInput { readonly descriptor: HistoricalDescriptor; readonly expectedStageRevision: string; readonly startOrdinal: string; readonly endOrdinal: string; readonly entries: readonly HistoricalEntry[]; readonly limit: number; readonly maxBytes: number }
export interface HistoricalReflectorInput { readonly descriptor: HistoricalDescriptor; readonly expectedStageRevision: string; readonly after: HistoricalCoordinate | null; readonly upperObserverRevision: string; readonly limit: number; readonly maxBytes: number; readonly observations: readonly HistoricalRecord[] }
export interface HistoricalEntryDisposition { readonly ordinal: string; readonly disposition: { readonly kind: "examined" } | { readonly kind: "excluded"; readonly reason: "generated_summary" | "runtime_bookkeeping" } }
export interface HistoricalIntakeResult { readonly outcome: "stored" | "duplicate" }
export interface HistoricalImportStatus { readonly descriptor: HistoricalDescriptor; readonly origin: HistoricalOrigin; readonly storedEventCount: string; readonly storedEncodedBytes: string; readonly sealed: boolean }
export interface HistoricalEntryPage { readonly descriptor: HistoricalDescriptor; readonly entries: readonly HistoricalEntry[]; readonly nextOrdinal: string }
export interface HistoricalHeaderPage { readonly descriptor: HistoricalDescriptor; readonly cut: HistoricalCut; readonly eligibleObserverRevision: string; readonly kind: "observation" | "reflection"; readonly headers: readonly HistoricalHeader[]; readonly next: HistoricalCoordinate | null }
export interface HistoricalDescriptorRequest extends ScopedStoreRequest { descriptor: HistoricalDescriptor }
export interface HistoricalFragmentPlanRequest extends HistoricalDescriptorRequest { ordinal: string }
export interface CommitHistoricalObserverFragmentRequest extends ScopedStoreRequest { batchId: string; input: HistoricalFragmentInput; records: readonly MemoryRecord[] }
export interface HistoricalStatusRequest extends ScopedStoreRequest { importId: string }
export interface AppendHistoricalEntriesRequest extends HistoricalDescriptorRequest { startOrdinal: string; entries: readonly HistoricalInputEntry[] }
export interface HistoricalEntriesRequest extends HistoricalDescriptorRequest { startOrdinal: string; limit: number; maxBytes: number }
export interface HistoricalProgressRequest extends HistoricalDescriptorRequest { stage: RecorderStage }
export interface PrepareHistoricalRequest extends HistoricalDescriptorRequest { limit: number; maxBytes: number }
export interface CommitHistoricalObserverRequest extends ScopedStoreRequest { batchId: string; input: HistoricalObserverInput; dispositions: readonly HistoricalEntryDisposition[]; records: readonly MemoryRecord[] }
export interface CommitHistoricalReflectorRequest extends ScopedStoreRequest { batchId: string; input: HistoricalReflectorInput; records: readonly MemoryRecord[] }
export interface HistoricalHeadersRequest extends HistoricalDescriptorRequest { kind: "observation" | "reflection"; cut: HistoricalCut | null; after: HistoricalCoordinate | null; limit: number }
export interface HistoricalBodyRequest extends HistoricalDescriptorRequest { cut: HistoricalCut; header: HistoricalHeader }
export interface HistoricalDispositionsRequest extends HistoricalDescriptorRequest { startOrdinal: string; limit: number }
export const HISTORICAL_OPERATIONS = ["read_historical_fragment_plan", "commit_historical_observer_fragment", "begin_historical_import", "read_historical_import_status", "append_historical_entries", "seal_historical_import", "read_sealed_historical_entries", "read_historical_source_headers", "read_historical_entries_bound", "read_historical_stage_progress", "prepare_historical_observer", "prepare_historical_reflector", "commit_historical_observer", "commit_historical_reflector", "read_historical_record_headers", "read_historical_record_body", "read_historical_dispositions"] as const;
export type HistoricalOperation = typeof HISTORICAL_OPERATIONS[number];
export type HistoricalReply = HistoricalFragmentPlan | HistoricalIntakeResult | HistoricalImportStatus | HistoricalEntryPage | HistoricalSourceHeaderPage | HistoricalStageProgress | HistoricalObserverInput | HistoricalReflectorInput | HistoricalCommitResult | HistoricalHeaderPage | HistoricalRecord | readonly HistoricalEntryDisposition[] | null;
type Data = Record<string, unknown>;
const PAGE = 2 * 1024 * 1024, OUTPUT = 512 * 1024, I64 = "9223372036854775807";
const ORIGIN: HistoricalOrigin = Object.freeze({ kind: "historical_snapshot", acceptance: "acceptance_unknown" });
const rev = (v: unknown, positive = false) => counter(v, I64, positive);
const ordinal = (v: unknown) => counter(v, "100000");
const le = (a: string, b: string) => BigInt(a) <= BigInt(b);
function sameScope(a: RuntimeScope, b: RuntimeScope): void { for (const k of scopeKeys) if (a[k] !== b[k]) invalid(); }
function equal(a: unknown, b: unknown): void { if (!same(a, b)) invalid(); }
function origin(v: unknown): HistoricalOrigin { const o = plainData(v, ["kind", "acceptance"]); equal(o, ORIGIN); return ORIGIN; }
function kind(v: unknown): "observation" | "reflection" { if (v !== "observation" && v !== "reflection") invalid(); return v; }
// Fixed core projections only. Lossless raw numeric tokens are never applied to rawJson or other opaque strings.
export function numeric(v: string): unknown { return (JSON as typeof JSON & { rawJSON(value: string): unknown }).rawJSON(v); }
export function coreDescriptor(d: HistoricalDescriptor) { return { scope: coreScope(d.scope), import_id: d.importId, source_format: d.sourceFormat, snapshot_digest: d.snapshotDigest, expected_event_count: numeric(d.expectedEventCount), expected_encoded_bytes: numeric(d.expectedEncodedBytes) }; }
export function coreNative(n: HistoricalNativeMetadata) { return { entry_id: n.entryId, parent_entry_id: n.parentEntryId, timestamp: n.timestamp.kind === "unknown" ? "Unknown" : { UnixMillis: numeric(n.timestamp.value) } }; }
function coreCoordinate(c: HistoricalCoordinate | null): unknown { return c === null ? null : { stage_revision: numeric(c.stageRevision), append_ordinal: numeric(c.appendOrdinal) }; }
function coreHeader(h: HistoricalHeader) { return { id: h.id, kind: h.kind === "observation" ? "Observation" : "Reflection", coordinate: coreCoordinate(h.coordinate), span: { start_ordinal: numeric(h.span.startOrdinal), end_ordinal: numeric(h.span.endOrdinal) }, payload_digest: h.payloadDigest, encoded_bytes: numeric(h.encodedBytes), origin: h.origin, reflected: h.reflected }; }
export function coreSourceHeader(h: HistoricalSourceHeader) { return { ordinal: numeric(h.ordinal), native: coreNative(h.native), source: coreSource(h.source), origin: h.origin, encoded_bytes: numeric(h.encodedBytes) }; }
export function coreEntry(e: HistoricalEntry) { return { ordinal: numeric(e.ordinal), raw_json: e.rawJson, native: coreNative(e.native), source: coreSource(e.source), origin: e.origin }; }
export { coreJson as historicalCoreJson };
function coreJson(v: unknown): string { return JSON.stringify(v, (key, value) => (key === "sequence" || key === "UnixMillis") && typeof value === "string" ? numeric(value) : value); }
function bytes(v: unknown): number { return Buffer.byteLength(coreJson(v)); }
export function historicalDescriptor(v: unknown, s: RuntimeScope): HistoricalDescriptor {
  const d = plainData(v, ["scope", "importId", "sourceFormat", "snapshotDigest", "expectedEventCount", "expectedEncodedBytes"]), scope = Object.freeze(runtimeScope(d.scope)); sameScope(scope, s);
  const r = Object.freeze({ scope, importId: id(d.importId), sourceFormat: id(d.sourceFormat), snapshotDigest: digest(d.snapshotDigest), expectedEventCount: ordinal(d.expectedEventCount), expectedEncodedBytes: counter(d.expectedEncodedBytes, "536870912") });
  if (BigInt(r.expectedEncodedBytes) < BigInt(r.expectedEventCount) * 3n || (r.expectedEventCount === "0" && r.expectedEncodedBytes !== "0") || bytes(coreDescriptor(r)) > 32768) invalid();
  return r;
}
function native(v: unknown): HistoricalNativeMetadata {
  const n = plainData(v, ["entryId", "parentEntryId", "timestamp"]), r = Object.freeze({ entryId: id(n.entryId), parentEntryId: optionalId(n.parentEntryId), timestamp: timestamp(n.timestamp) });
  if (bytes(coreNative(r)) > 16384) invalid(); return r;
}
function intake(v: unknown): HistoricalInputEntry { const e = plainData(v, ["rawJson", "native"]); return Object.freeze({ rawJson: text(e.rawJson, PAGE), native: native(e.native) }); }
export function historicalSource(v: unknown): RecorderSource {
  const s = source(v); if (!/^historical:[a-f0-9]{64}$/.test(s.entryId) || s.parentEntryId !== null || s.sequence !== null) invalid(); digest(s.contentDigest); return s;
}
export function derivedSourceId(d: HistoricalDescriptor, ordinal: string, contentDigest: string): string {
  const tuple = coreJson([coreScope(d.scope), d.importId, d.snapshotDigest, numeric(ordinal), contentDigest]);
  return `historical:${createHash("sha256").update("om-historical-source-id-v1\0").update(tuple).digest("hex")}`;
}
export function sourceHeader(v: unknown, d: HistoricalDescriptor): HistoricalSourceHeader {
  const h = plainData(v, ["ordinal", "native", "source", "origin", "encodedBytes"]);
  const r = Object.freeze({ ordinal: ordinal(h.ordinal), native: native(h.native), source: historicalSource(h.source), origin: origin(h.origin), encodedBytes: counter(h.encodedBytes, String(PAGE), true) });
  if (!le(r.ordinal, d.expectedEventCount) || r.ordinal === d.expectedEventCount || BigInt(r.encodedBytes) < 2n || r.source.entryId !== derivedSourceId(d, r.ordinal, r.source.contentDigest)) invalid();
  equal(r.source.timestamp, r.native.timestamp); return r;
}
export function historicalRecordSource(v: unknown): RecorderSource {
  const s = source(v);
  if (!/^historical(?:-fragment)?:[a-f0-9]{64}$/.test(s.entryId) || s.parentEntryId !== null || s.sequence !== null) invalid();
  digest(s.contentDigest); return s;
}
function sourceHeaders(v: unknown, d: HistoricalDescriptor, start: string | null, limit: number, maxBytes: number): readonly HistoricalSourceHeader[] {
  const hs = array(v, limit).map((v, i) => {
    const h = sourceHeader(v, d);
    // Bound requests supply their own exact start, not a stage cursor.
    if (start === null) start = h.ordinal;
    if (h.ordinal !== (BigInt(start) + BigInt(i)).toString()) invalid();
    return h;
  });
  if (hs.reduce((n, h) => n + BigInt(h.encodedBytes), 0n) > BigInt(maxBytes) || new Set(hs.map(h => h.native.entryId)).size !== hs.length || bytes(hs.map(coreSourceHeader)) > OUTPUT) invalid();
  return Object.freeze(hs);
}
export function entryHeader(e: HistoricalEntry): HistoricalSourceHeader { return { ordinal: e.ordinal, native: e.native, source: e.source, origin: e.origin, encodedBytes: String(Buffer.byteLength(e.rawJson)) }; }
export function entry(v: unknown, d: HistoricalDescriptor): HistoricalEntry {
  const e = plainData(v, ["ordinal", "rawJson", "native", "source", "origin"]);
  const r = Object.freeze({ ordinal: ordinal(e.ordinal), rawJson: text(e.rawJson, PAGE), native: native(e.native), source: historicalSource(e.source), origin: origin(e.origin) });
  if (!le(r.ordinal, d.expectedEventCount) || r.ordinal === d.expectedEventCount) invalid();
  const contentDigest = createHash("sha256").update("om-historical-event-json-v1\0").update(r.rawJson).digest("hex");
  const sourceId = derivedSourceId(d, r.ordinal, contentDigest);
  if (r.source.contentDigest !== contentDigest || r.source.entryId !== sourceId) invalid(); equal(r.source.timestamp, r.native.timestamp); return r;
}
function entries(v: unknown, d: HistoricalDescriptor, start: string, limit: number, maxBytes: number): readonly HistoricalEntry[] {
  const es = array(v, limit).map((e, i) => { const r = entry(e, d); if (r.ordinal !== (BigInt(start) + BigInt(i)).toString()) invalid(); return r; });
  if (es.reduce((n, e) => n + Buffer.byteLength(e.rawJson), 0) > maxBytes || new Set(es.map(e => e.native.entryId)).size !== es.length) invalid(); return Object.freeze(es);
}
function coordinate(v: unknown): HistoricalCoordinate { const c = plainData(v, ["stageRevision", "appendOrdinal"]); return Object.freeze({ stageRevision: rev(c.stageRevision, true), appendOrdinal: counter(c.appendOrdinal, "63") }); }
function compare(a: HistoricalCoordinate, b: HistoricalCoordinate): number { return BigInt(a.stageRevision) === BigInt(b.stageRevision) ? Math.sign(Number(BigInt(a.appendOrdinal) - BigInt(b.appendOrdinal))) : BigInt(a.stageRevision) < BigInt(b.stageRevision) ? -1 : 1; }
function cut(v: unknown): HistoricalCut {
  const c = plainData(v, ["observerRevision", "reflectorRevision", "reflectedAfter"]), r = Object.freeze({ observerRevision: rev(c.observerRevision), reflectorRevision: rev(c.reflectorRevision), reflectedAfter: c.reflectedAfter === null ? null : coordinate(c.reflectedAfter) });
  if ((r.reflectorRevision === "0") !== (r.reflectedAfter === null) || (r.reflectedAfter !== null && !le(r.reflectedAfter.stageRevision, r.observerRevision))) invalid(); return r;
}
function header(v: unknown, d: HistoricalDescriptor, c?: HistoricalCut): HistoricalHeader {
  const h = plainData(v, ["id", "kind", "coordinate", "span", "payloadDigest", "encodedBytes", "origin", "reflected"]), p = plainData(h.span, ["startOrdinal", "endOrdinal"]);
  if (typeof h.reflected !== "boolean" || typeof h.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(h.payloadDigest)) invalid();
  const r = Object.freeze({ id: id(h.id), kind: kind(h.kind), coordinate: coordinate(h.coordinate), span: Object.freeze({ startOrdinal: ordinal(p.startOrdinal), endOrdinal: ordinal(p.endOrdinal) }), payloadDigest: h.payloadDigest, encodedBytes: counter(h.encodedBytes, String(OUTPUT), true), origin: origin(h.origin), reflected: h.reflected });
  if (!le(r.span.startOrdinal, r.span.endOrdinal) || !le(r.span.endOrdinal, d.expectedEventCount) || r.span.endOrdinal === d.expectedEventCount || (r.kind === "reflection" && r.reflected)) invalid();
  if (c) {
    if (!le(r.coordinate.stageRevision, r.kind === "observation" ? c.observerRevision : c.reflectorRevision)) invalid();
    if (r.kind === "observation" && r.reflected !== (c.reflectedAfter !== null && compare(r.coordinate, c.reflectedAfter) <= 0)) invalid();
  }
  return r;
}
function historicalRecord(v: unknown, d: HistoricalDescriptor, c: HistoricalCut): HistoricalRecord {
  const r = plainData(v, ["header", "record"]), h = header(r.header, d, c), record = memoryRecord(r.record);
  if (record.id !== h.id || record.derivation.kind !== h.kind) invalid();
  if (record.derivation.kind === "observation") for (const s of record.derivation.sources) historicalRecordSource(s);
  const payload = coreRecordPayload(record), payloadDigest = `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(payload).digest("hex")}`;
  if (String(Buffer.byteLength(payload)) !== h.encodedBytes || payloadDigest !== h.payloadDigest) invalid();
  return Object.freeze({ header: h, record });
}
/** Bounded source page plus saved revision, also valid during a partial event.
 * This is not a whole-event commit input until its cursor invariant is checked. */
export function historicalObserverPage(v: unknown, s: RuntimeScope): HistoricalObserverInput {
  const i = plainData(v, ["descriptor", "expectedStageRevision", "startOrdinal", "endOrdinal", "entries", "limit", "maxBytes"]), descriptor = historicalDescriptor(i.descriptor, s);
  const startOrdinal = ordinal(i.startOrdinal), endOrdinal = ordinal(i.endOrdinal), expectedStageRevision = rev(i.expectedStageRevision), limit = bounded(i.limit, 16), maxBytes = bounded(i.maxBytes, PAGE);
  const es = entries(i.entries, descriptor, startOrdinal, limit, maxBytes);
  if (!es.length || endOrdinal !== (BigInt(startOrdinal) + BigInt(es.length)).toString() || !le(endOrdinal, descriptor.expectedEventCount)) invalid();
  const r = Object.freeze({ descriptor, expectedStageRevision, startOrdinal, endOrdinal, entries: es, limit, maxBytes });
  if (bytes({ descriptor: coreDescriptor(descriptor), expected_stage_revision: numeric(expectedStageRevision), start_ordinal: numeric(startOrdinal), end_ordinal: numeric(endOrdinal), entries: es.map(coreEntry), limit, max_bytes: maxBytes }) > 8 * 1024 * 1024) invalid(); return r;
}
export function historicalObserverInput(v: unknown, s: RuntimeScope): HistoricalObserverInput {
  const input = historicalObserverPage(v, s);
  if ((input.expectedStageRevision === "0") !== (input.startOrdinal === "0")) invalid();
  return input;
}
export function historicalReflectorInput(v: unknown, s: RuntimeScope): HistoricalReflectorInput {
  const i = plainData(v, ["descriptor", "expectedStageRevision", "after", "upperObserverRevision", "limit", "maxBytes", "observations"]), descriptor = historicalDescriptor(i.descriptor, s), expectedStageRevision = rev(i.expectedStageRevision), after = i.after === null ? null : coordinate(i.after), upperObserverRevision = rev(i.upperObserverRevision), limit = bounded(i.limit, 64), maxBytes = bounded(i.maxBytes, PAGE);
  if ((expectedStageRevision === "0") !== (after === null) || (after !== null && !le(after.stageRevision, upperObserverRevision))) invalid();
  const c = { observerRevision: upperObserverRevision, reflectorRevision: expectedStageRevision, reflectedAfter: after };
  let previous = after; const ids = new Set<string>();
  const observations = array(i.observations, limit).map(v => { const r = historicalRecord(v, descriptor, c); if (r.header.kind !== "observation" || r.header.reflected || ids.has(r.header.id) || (previous !== null && compare(r.header.coordinate, previous) <= 0)) invalid(); previous = r.header.coordinate; ids.add(r.header.id); return r; });
  if (!observations.length) invalid();
  const r = Object.freeze({ descriptor, expectedStageRevision, after, upperObserverRevision, limit, maxBytes, observations: Object.freeze(observations) });
  if (bytes({ descriptor: coreDescriptor(descriptor), expected_stage_revision: numeric(expectedStageRevision), after: coreCoordinate(after), upper_observer_revision: numeric(upperObserverRevision), limit, max_bytes: maxBytes, observations: observations.map(o => ({ header: coreHeader(o.header), record: coreRecord(o.record) })) }) > maxBytes) invalid(); return r;
}
function disposition(v: unknown): HistoricalEntryDisposition {
  const e = plainData(v, ["ordinal", "disposition"]), d = plainData(e.disposition, ["kind", "reason"], ["reason"]);
  if (d.kind === "examined") { plainData(e.disposition, ["kind"]); return Object.freeze({ ordinal: ordinal(e.ordinal), disposition: Object.freeze({ kind: "examined" }) }); }
  if (d.kind !== "excluded" || (d.reason !== "generated_summary" && d.reason !== "runtime_bookkeeping")) invalid();
  return Object.freeze({ ordinal: ordinal(e.ordinal), disposition: Object.freeze({ kind: "excluded", reason: d.reason }) });
}
function cursor(v: unknown, stage: RecorderStage, d: HistoricalDescriptor): HistoricalCursor {
  const c = plainData(v, stage === "observer" ? ["stage", "nextOrdinal", "fragment"] : ["stage", "after"]); if (c.stage !== stage) invalid();
  if (stage === "observer") {
    const nextOrdinal = ordinal(c.nextOrdinal);
    const f = c.fragment === null ? null : plainData(c.fragment, ["manifestDigest", "nextFragment"]);
    const fragment = f === null ? null : Object.freeze({ manifestDigest: digest(f.manifestDigest), nextFragment: counter(f.nextFragment, "1023", true) });
    if (!le(nextOrdinal, d.expectedEventCount) || (fragment !== null && nextOrdinal === d.expectedEventCount)) invalid();
    return Object.freeze({ stage, nextOrdinal, fragment });
  }
  return Object.freeze({ stage, after: c.after === null ? null : coordinate(c.after) });
}
function result(v: unknown, stage: RecorderStage, d: HistoricalDescriptor): HistoricalCommitResult {
  const r = plainData(v, ["stageRevision", "cursor", "recordIds"]), recordIds = array(r.recordIds, 64).map(id), cur = cursor(r.cursor, stage, d), stageRevision = rev(r.stageRevision, true);
  if (new Set(recordIds).size !== recordIds.length || (cur.stage === "observer" && cur.nextOrdinal === "0" && cur.fragment === null) || (cur.stage === "reflector" && cur.after === null)) invalid();
  return Object.freeze({ stageRevision, cursor: cur, recordIds: Object.freeze(recordIds) });
}
export function historicalRequestFields(op: HistoricalOperation): readonly string[] {
  switch (op) {
    case "read_historical_import_status": return ["importId"];
    case "read_historical_fragment_plan": return ["descriptor", "ordinal"];
    case "commit_historical_observer_fragment": return ["batchId", "input", "records"];
    case "append_historical_entries": return ["descriptor", "startOrdinal", "entries"];
    case "read_sealed_historical_entries": case "read_historical_source_headers": return ["descriptor", "startOrdinal", "limit", "maxBytes"];
    case "read_historical_entries_bound": return ["descriptor", "headers", "maxBytes"];
    case "read_historical_stage_progress": return ["descriptor", "stage"];
    case "prepare_historical_observer": case "prepare_historical_reflector": return ["descriptor", "limit", "maxBytes"];
    case "commit_historical_observer": return ["batchId", "input", "dispositions", "records"];
    case "commit_historical_reflector": return ["batchId", "input", "records"];
    case "read_historical_record_headers": return ["descriptor", "kind", "cut", "after", "limit"];
    case "read_historical_record_body": return ["descriptor", "cut", "header"];
    case "read_historical_dispositions": return ["descriptor", "startOrdinal", "limit"];
    default: return ["descriptor"];
  }
}
export function captureHistoricalCommand(op: HistoricalOperation, r: Data, s: RuntimeScope): Data {
  if (op === "read_historical_import_status") return { importId: id(r.importId) };
  if (op === "commit_historical_observer_fragment") {
    const input = historicalFragmentInput(r.input, s), records = memoryRecords(r.records);
    const f = input.plan.fragments[Number(input.fragmentIndex)];
    const expected = historicalRecordSource({ entryId: f.fragmentId, parentEntryId: null, sequence: null, contentDigest: f.bodyDigest, timestamp: input.entry.source.timestamp });
    for (const record of records) {
      if (record.derivation.kind !== "observation") invalid();
      for (const src of record.derivation.sources) equal(historicalRecordSource(src), expected);
    }
    return { batchId: id(r.batchId), input, records };
  }
  if (op === "commit_historical_observer") {
    const input = historicalObserverInput(r.input, s), dispositions = Object.freeze(array(r.dispositions, 16).map(disposition)), records = memoryRecords(r.records);
    if (dispositions.length !== input.entries.length) invalid();
    dispositions.forEach((d, i) => { if (d.ordinal !== input.entries[i].ordinal) invalid(); });
    for (const r of records) {
      if (r.derivation.kind !== "observation") invalid();
      for (const src of r.derivation.sources) { const i = input.entries.findIndex(e => e.source.entryId === src.entryId); if (i < 0 || dispositions[i].disposition.kind !== "examined") invalid(); equal(src, input.entries[i].source); }
    }
    return { batchId: id(r.batchId), input, dispositions, records };
  }
  if (op === "commit_historical_reflector") {
    const input = historicalReflectorInput(r.input, s), records = memoryRecords(r.records);
    for (const r of records) { if (r.derivation.kind !== "reflection" || r.derivation.observationIds.some(id => !input.observations.some(o => o.header.id === id))) invalid(); }
    return { batchId: id(r.batchId), input, records };
  }
  const descriptor = historicalDescriptor(r.descriptor, s);
  switch (op) {
    case "read_historical_fragment_plan": { const n = ordinal(r.ordinal); if (!le(n, descriptor.expectedEventCount) || n === descriptor.expectedEventCount) invalid(); return { descriptor, ordinal: n }; }
    case "append_historical_entries": {
      const startOrdinal = ordinal(r.startOrdinal), es = Object.freeze(array(r.entries, 16).map(intake));
      if (!es.length || BigInt(startOrdinal) + BigInt(es.length) > BigInt(descriptor.expectedEventCount) || es.reduce((n, e) => n + Buffer.byteLength(e.rawJson), 0) > PAGE || new Set(es.map(e => e.native.entryId)).size !== es.length) invalid();
      return { descriptor, startOrdinal, entries: es };
    }
    case "read_historical_entries_bound": {
      const maxBytes = bounded(r.maxBytes, PAGE), headers = sourceHeaders(r.headers, descriptor, null, 16, maxBytes);
      if (!headers.length) invalid();
      return { descriptor, headers, maxBytes };
    }
    case "read_sealed_historical_entries": case "read_historical_source_headers": { const startOrdinal = ordinal(r.startOrdinal); if (!le(startOrdinal, descriptor.expectedEventCount)) invalid(); return { descriptor, startOrdinal, limit: bounded(r.limit, 16), maxBytes: bounded(r.maxBytes, PAGE) }; }
    case "read_historical_stage_progress": if (r.stage !== "observer" && r.stage !== "reflector") invalid(); return { descriptor, stage: r.stage };
    case "prepare_historical_observer": case "prepare_historical_reflector": return { descriptor, limit: bounded(r.limit, op === "prepare_historical_observer" ? 16 : 64), maxBytes: bounded(r.maxBytes, PAGE) };
    case "read_historical_record_headers": { const c = r.cut === null ? null : cut(r.cut), k = kind(r.kind), after = r.after === null ? null : coordinate(r.after); if (after !== null && (c === null || !le(after.stageRevision, k === "observation" ? c.observerRevision : c.reflectorRevision))) invalid(); return { descriptor, kind: k, cut: c, after, limit: bounded(r.limit, 64) }; }
    case "read_historical_record_body": { const c = cut(r.cut); return { descriptor, cut: c, header: header(r.header, descriptor, c) }; }
    case "read_historical_dispositions": { const startOrdinal = ordinal(r.startOrdinal); if (!le(startOrdinal, descriptor.expectedEventCount)) invalid(); return { descriptor, startOrdinal, limit: bounded(r.limit, 16) }; }
    default: return { descriptor };
  }
}
export function validateHistoricalReply(op: HistoricalOperation, v: unknown, c: Data, s: RuntimeScope): HistoricalReply {
  if (op === "begin_historical_import" || op === "append_historical_entries" || op === "seal_historical_import") { const r = plainData(v, ["outcome"]); if (r.outcome !== "stored" && r.outcome !== "duplicate") invalid(); return Object.freeze({ outcome: r.outcome }); }
  if (op === "read_historical_import_status") {
    if (v === null) return null;
    const r = plainData(v, ["descriptor", "origin", "storedEventCount", "storedEncodedBytes", "sealed"]), descriptor = historicalDescriptor(r.descriptor, s), storedEventCount = ordinal(r.storedEventCount), storedEncodedBytes = counter(r.storedEncodedBytes, descriptor.expectedEncodedBytes);
    if (descriptor.importId !== c.importId || !le(storedEventCount, descriptor.expectedEventCount) || typeof r.sealed !== "boolean" || BigInt(storedEncodedBytes) < BigInt(storedEventCount) * 3n || (storedEventCount === "0" && storedEncodedBytes !== "0") || (r.sealed && (storedEventCount !== descriptor.expectedEventCount || storedEncodedBytes !== descriptor.expectedEncodedBytes))) invalid();
    return Object.freeze({ descriptor, origin: origin(r.origin), storedEventCount, storedEncodedBytes, sealed: r.sealed });
  }
  if (op === "commit_historical_observer_fragment") {
    const i = c.input as HistoricalFragmentInput, r = result(v, "observer", i.descriptor), next = BigInt(i.fragmentIndex) + 1n;
    const expected = next === BigInt(i.plan.fragments.length)
      ? { stage: "observer", nextOrdinal: (BigInt(i.entry.ordinal) + 1n).toString(), fragment: null }
      : { stage: "observer", nextOrdinal: i.entry.ordinal, fragment: { manifestDigest: i.plan.manifestDigest, nextFragment: next.toString() } };
    if (r.stageRevision !== (BigInt(i.expectedStageRevision) + 1n).toString()) invalid(); equal(r.cursor, expected); equal(r.recordIds, (c.records as readonly MemoryRecord[]).map(r => r.id)); return r;
  }
  if (op === "commit_historical_observer" || op === "commit_historical_reflector") {
    const i = c.input as HistoricalObserverInput | HistoricalReflectorInput, stage = op === "commit_historical_observer" ? "observer" : "reflector", r = result(v, stage, i.descriptor);
    const expected = "entries" in i ? { stage: "observer", nextOrdinal: i.endOrdinal, fragment: null } : { stage: "reflector", after: i.observations[i.observations.length - 1].header.coordinate };
    if (r.stageRevision !== (BigInt(i.expectedStageRevision) + 1n).toString()) invalid(); equal(r.cursor, expected); equal(r.recordIds, (c.records as readonly MemoryRecord[]).map(r => r.id)); return r;
  }
  const d = c.descriptor as HistoricalDescriptor;
  if (op === "read_historical_fragment_plan") {
    if (v === null) return null;
    const p = historicalFragmentPlan(v, s); equal(p.manifest.descriptor, d); equal(p.manifest.parent.ordinal, c.ordinal); return p;
  }
  if (op === "prepare_historical_observer" || op === "prepare_historical_reflector") { if (v === null) return null; const i = op === "prepare_historical_observer" ? historicalObserverInput(v, s) : historicalReflectorInput(v, s); equal(i.descriptor, d); if (i.limit !== c.limit || i.maxBytes !== c.maxBytes) invalid(); return i; }
  if (op === "read_historical_source_headers") {
    const r = plainData(v, ["descriptor", "headers", "nextOrdinal"]); equal(historicalDescriptor(r.descriptor, s), d);
    const hs = sourceHeaders(r.headers, d, c.startOrdinal as string, c.limit as number, c.maxBytes as number), nextOrdinal = ordinal(r.nextOrdinal);
    if (nextOrdinal !== (BigInt(c.startOrdinal as string) + BigInt(hs.length)).toString() || !le(nextOrdinal, d.expectedEventCount) || (!hs.length && nextOrdinal !== d.expectedEventCount)) invalid();
    return Object.freeze({ descriptor: d, headers: hs, nextOrdinal });
  }
  if (op === "read_sealed_historical_entries" || op === "read_historical_entries_bound") {
    const r = plainData(v, ["descriptor", "entries", "nextOrdinal"]); equal(historicalDescriptor(r.descriptor, s), d);
    const hs = c.headers as readonly HistoricalSourceHeader[], bound = op === "read_historical_entries_bound";
    const start = bound ? hs[0].ordinal : c.startOrdinal as string;
    const es = entries(r.entries, d, start, bound ? hs.length : c.limit as number, c.maxBytes as number), nextOrdinal = ordinal(r.nextOrdinal);
    if (nextOrdinal !== (BigInt(start) + BigInt(es.length)).toString() || !le(nextOrdinal, d.expectedEventCount) || (!es.length && nextOrdinal !== d.expectedEventCount)) invalid();
    if (bound) equal(es.map(entryHeader), hs);
    return Object.freeze({ descriptor: d, entries: es, nextOrdinal });
  }
  if (op === "read_historical_record_headers") {
    const r = plainData(v, ["descriptor", "cut", "eligibleObserverRevision", "kind", "headers", "next"]); equal(historicalDescriptor(r.descriptor, s), d); if (r.kind !== c.kind) invalid(); const ct = cut(r.cut); if (c.cut !== null) equal(ct, c.cut);
    const eligibleObserverRevision = rev(r.eligibleObserverRevision);
    if (!le(eligibleObserverRevision, ct.observerRevision) || (ct.reflectedAfter !== null && !le(ct.reflectedAfter.stageRevision, eligibleObserverRevision))) invalid();
    let previous = c.after as HistoricalCoordinate | null; const ids = new Set<string>();
    const hs = array(r.headers, c.limit as number).map(v => { const h = header(v, d, ct); if (h.kind !== c.kind || ids.has(h.id) || (previous !== null && compare(h.coordinate, previous) <= 0)) invalid(); previous = h.coordinate; ids.add(h.id); return h; });
    const next = r.next === null ? null : coordinate(r.next); equal(next, hs.length ? hs[hs.length - 1].coordinate : null); return Object.freeze({ descriptor: d, cut: ct, eligibleObserverRevision, kind: kind(r.kind), headers: Object.freeze(hs), next });
  }
  if (op === "read_historical_record_body") { const r = historicalRecord(v, d, c.cut as HistoricalCut); equal(r.header, c.header); return r; }
  if (op === "read_historical_dispositions") { return Object.freeze(array(v, c.limit as number).map((v, i) => { const d0 = disposition(v); if (d0.ordinal !== (BigInt(c.startOrdinal as string) + BigInt(i)).toString() || !le(d0.ordinal, d.expectedEventCount) || d0.ordinal === d.expectedEventCount) invalid(); return d0; })); }
  const p = plainData(v, ["stage", "revision", "cursor", "lastBatchId", "lastBatchDigest", "lastResult"]); if (p.stage !== c.stage) invalid(); const stage = c.stage as RecorderStage, revision = rev(p.revision), cur = cursor(p.cursor, stage, d), lastBatchId = optionalId(p.lastBatchId), lastBatchDigest = p.lastBatchDigest === null ? null : digest(p.lastBatchDigest), lastResult = p.lastResult === null ? null : result(p.lastResult, stage, d);
  if (revision === "0" ? lastBatchId !== null || lastBatchDigest !== null || lastResult !== null : lastBatchId === null || lastBatchDigest === null || lastResult === null || lastResult.stageRevision !== revision || !same(lastResult.cursor, cur)) invalid();
  if ((cur.stage === "observer" && (revision === "0" ? cur.nextOrdinal !== "0" || cur.fragment !== null : cur.nextOrdinal === "0" && cur.fragment === null)) || (cur.stage === "reflector" && (revision === "0") !== (cur.after === null))) invalid();
  return Object.freeze({ stage, revision, cursor: cur, lastBatchId, lastBatchDigest, lastResult });
}
