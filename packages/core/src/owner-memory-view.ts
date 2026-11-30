// Protected pure owner views. Rust owns rendering and whole-record selection.
import { memoryOwner } from "./installed-intake-wire.ts";
import { plainData, id, text } from "./admission-wire.ts";
import { array, invalid, same } from "./recording-wire.ts";
import { coreClassification, coreRecord, coreTime } from "./memory-record-wire.ts";
import { coreOwner, coreOwnerHeader, captureOwnerBody } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord } from "./installed-stage-wire.ts";
import { compareOwnerPosition, coreOwnerBounds, coreOwnerPositioned, coreOwnerSnapshot, ownerSnapshot, ownerSnapshotDigest, ownerPositioned, parseOwnerReply } from "./owner-memory-wire.ts";
import type { OwnerActiveMemorySnapshot, PositionedOwnerRecord } from "./owner-memory-wire.ts";
import { PREAMBLE, REFLECTIONS, fit, failure, ownCode, limit, counts, count, validateRenderedText } from "./memory-view.ts";
import type { CurrentMemoryRendering, MemoryOrientationSelection, MemoryViewFailure } from "./memory-view.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
export interface OwnerPriorMemory {
  readonly id: string; readonly recordKind: "observation" | "reflection"; readonly text: string;
  readonly sourceTime: import("./recording-wire.ts").EvidenceTimestamp; readonly eventTime: import("./recording-wire.ts").EvidenceTimestamp;
  readonly importance: "critical" | "high" | "medium" | "low"; readonly classification: import("./policy/types.ts").Classification;
  /** Captured full-header commitment, not a freshness or membership receipt. */
  readonly headerBinding: Readonly<Pick<import("./installed-stage-wire.ts").OwnerRecordHeader, "integrityDigest" | "payloadDigest" | "birthWindow" | "createdRevision" | "appendOrdinal">>;
}
/** Protected data only, not a model disclosure grant or citable evidence. */
export interface ProtectedOwnerOrientation {
  readonly purpose: "bounded_orientation"; readonly identity: CapturedOwnerMemoryIdentity; readonly selected: readonly OwnerPriorMemory[];
}
export interface CapturedOwnerMemoryInput { readonly snapshot: OwnerActiveMemorySnapshot; readonly bodies: readonly BoundOwnerRecord[] }
export interface CapturedOwnerMemoryIdentity { readonly owner: OwnerActiveMemorySnapshot["owner"]; readonly window: string; readonly cut: string; readonly viewVersion: string; readonly snapshotDigest: string }
export interface CurrentOwnerMemoryRendering extends Omit<CurrentMemoryRendering, "identity" | "rendererVersion"> { readonly identity: CapturedOwnerMemoryIdentity; readonly rendererVersion: "om-owner-memory-jsonl-v1" }
export interface OwnerMemoryOrientationSelection extends Omit<MemoryOrientationSelection, "identity" | "selected"> { readonly identity: CapturedOwnerMemoryIdentity; readonly selected: readonly PositionedOwnerRecord[] }
export type RenderOwnerCurrentMemoryResult = { readonly wireVersion: 1; readonly status: "owner_rendered"; readonly result: CurrentOwnerMemoryRendering } | MemoryViewFailure;
export type SelectOwnerMemoryOrientationResult = { readonly wireVersion: 1; readonly status: "owner_orientation"; readonly result: OwnerMemoryOrientationSelection } | MemoryViewFailure;
const WIRE = 12 * 1024 * 1024, CORE = 8 * 1024 * 1024;
const CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "CANNOT_FIT", "NATIVE_FAILURE"] as const;
const size = (v: unknown) => Buffer.byteLength(historicalCoreJson(v));
/** Incremental complete-view accounting, shared with protected hydration. */
export function ownerMemoryInputBudget(snapshot: OwnerActiveMemorySnapshot): (body: BoundOwnerRecord) => void {
  let used = size({ snapshot: coreOwnerSnapshot(snapshot), bodies: [] }), n = 0;
  fit(used);
  return body => { used += size({ header: coreOwnerHeader(body.header), record: coreRecord(body.record) }) + Number(n++ > 0); fit(used); };
}
export function captureOwnerMemoryInput(input: unknown, operation: "owner_render" | "owner_orientation", encode = true) {
  const r = plainData(input, operation === "owner_render" ? ["snapshot", "bodies"] : ["snapshot", "bodies", "maxRecords", "maxTextBytes"]), snapshot = ownerSnapshot(r.snapshot);
  const headers = new Map(snapshot.active.map(p => [p.header.id,p])), supplied = array(r.bodies,4096), seen = new Set<string>();
  if (supplied.length !== headers.size) invalid();
  const charge = ownerMemoryInputBudget(snapshot);
  const bodies = Object.freeze(supplied.map(v => {
    const b = plainData(v,["header","record"]), h = plainData(b.header,["owner","birthWindow","createdAtMs","id","kind","createdRevision","appendOrdinal","admittedClassification","payloadDigest","lineage","integrityDigest"]), p = headers.get(id(h.id));
    if (!p || seen.has(p.header.id)) invalid();
    const result = captureOwnerBody(v,p.header), kind = result.record.derivation.kind;
    if ((p.origin === "observer" && kind !== "observation") || (p.origin === "reflector" && kind !== "reflection") || (p.origin === "maintenance" && kind !== "consolidated_observation" && kind !== "consolidated_reflection")) invalid();
    charge(result); seen.add(p.header.id); return result;
  }));
  const limits = operation === "owner_orientation" ? { maxRecords: limit(r.maxRecords,64), maxTextBytes: limit(r.maxTextBytes,65536) } : {};
  const json = encode ? JSON.stringify({ wireVersion: 1, operation, snapshot, bodies, ...limits }) : ""; fit(Buffer.byteLength(json),WIRE);
  return { snapshot, bodies, ...limits, json };
}
type Captured = ReturnType<typeof captureOwnerMemoryInput>;
export function ownerMemoryIdentity(v: unknown, s: OwnerActiveMemorySnapshot): CapturedOwnerMemoryIdentity {
  const expected = Object.freeze({ owner:s.owner, window:s.window, cut:s.cut, viewVersion:s.viewVersion, snapshotDigest:ownerSnapshotDigest(s) });
  const r = plainData(v,["owner","window","cut","viewVersion","snapshotDigest"]);
  memoryOwner(r.owner,s.owner);
  if (r.window !== expected.window || r.cut !== expected.cut || r.viewVersion !== expected.viewVersion || r.snapshotDigest !== expected.snapshotDigest) invalid();
  return expected;
}
export function coreOwnerMemoryIdentity(i: CapturedOwnerMemoryIdentity) { return { owner: coreOwner(i.owner), window:numeric(i.window), cut:numeric(i.cut), view_version:numeric(i.viewVersion), snapshot_digest:i.snapshotDigest }; }
function compareSource(a: PositionedOwnerRecord,b: PositionedOwnerRecord) { return compareOwnerPosition(a.bounds.end,b.bounds.end) || (BigInt(a.header.createdRevision) === BigInt(b.header.createdRevision) ? Number(BigInt(a.header.appendOrdinal)-BigInt(b.header.appendOrdinal)) : BigInt(a.header.createdRevision) < BigInt(b.header.createdRevision) ? -1 : 1); }
export function compareOwnerPresentation(a: PositionedOwnerRecord,b: PositionedOwnerRecord) { return a.header.kind === b.header.kind ? compareSource(a,b) : a.header.kind === "observation" ? -1 : 1; }
function* rows(c: CapturedOwnerMemoryInput): Generator<string> {
  yield PREAMBLE.replaceAll("om-memory-jsonl-v1","om-owner-memory-jsonl-v1"); let reflections = false;
  const bodies = new Map(c.bodies.map(b => [b.header.id,b.record]));
  for (const p of [...c.snapshot.active].sort(compareOwnerPresentation)) {
    if (p.header.kind === "reflection" && !reflections) { yield REFLECTIONS; reflections = true; }
    const b = bodies.get(p.header.id)!, m = b.metadata;
    yield historicalCoreJson({ id:b.id, text:b.text, source_bounds:coreOwnerBounds(p.bounds), source_time:coreTime(m.sourceTime), event_time:coreTime(m.eventTime), importance:m.importance[0].toUpperCase()+m.importance.slice(1), classification:coreClassification(p.header.admittedClassification) }) + "\n";
  }
  if (!reflections) yield REFLECTIONS;
}
function rendering(v: unknown,c: Captured): CurrentOwnerMemoryRendering {
  const r = plainData(v,["identity","rendererVersion","estimatorVersion","text","textSha256","emittedBytes","estimatedTokens","selectedIds"]), bound = ownerMemoryIdentity(r.identity,c.snapshot);
  if (r.rendererVersion !== "om-owner-memory-jsonl-v1" || r.estimatorVersion !== "utf8-ceil-div4-v1") invalid();
  const output = text(r.text,CORE), selectedIds = Object.freeze(array(r.selectedIds,4096).map(id));
  if (!same(selectedIds,[...c.snapshot.active].sort(compareOwnerPresentation).map(p=>p.header.id))) invalid();
  const emittedBytes = validateRenderedText(r,output,rows(c));
  const result = Object.freeze({ identity:bound, rendererVersion:r.rendererVersion, estimatorVersion:r.estimatorVersion, text:output, textSha256:r.textSha256 as string, emittedBytes, estimatedTokens:Math.ceil(emittedBytes/4), selectedIds });
  fit(size({ identity:coreOwnerMemoryIdentity(bound), renderer_version:result.rendererVersion, estimator_version:result.estimatorVersion, text:output, text_sha256:result.textSha256, emitted_bytes:emittedBytes, estimated_tokens:result.estimatedTokens, selected_ids:selectedIds })); return result;
}
function orientation(v: unknown,c: Captured): OwnerMemoryOrientationSelection {
  const r = plainData(v,["purpose","identity","selected","selectedTextBytes","totalCounts","selectedCounts","omittedCounts"]), bound = ownerMemoryIdentity(r.identity,c.snapshot);
  if (r.purpose !== "bounded_orientation") invalid();
  const { selected: expected, selectedTextBytes } = expectedOwnerOrientation(c, c.maxRecords!, c.maxTextBytes!);
  const selected = Object.freeze(array(r.selected,64).map(v=>ownerPositioned(v,c.snapshot.owner))), totalCounts = counts(r.totalCounts), selectedCounts = counts(r.selectedCounts), omittedCounts = counts(r.omittedCounts);
  if (!same(selected,expected) || r.selectedTextBytes !== selectedTextBytes || !same(totalCounts,count(c.snapshot.active)) || !same(selectedCounts,count(expected)) || !same(omittedCounts,{ observations:totalCounts.observations-selectedCounts.observations, reflections:totalCounts.reflections-selectedCounts.reflections })) invalid();
  const result = Object.freeze({ purpose:r.purpose, identity:bound, selected, selectedTextBytes, totalCounts, selectedCounts, omittedCounts });
  fit(size({ purpose:result.purpose, identity:coreOwnerMemoryIdentity(bound), selected:selected.map(coreOwnerPositioned), selected_text_bytes:selectedTextBytes, total_counts:totalCounts, selected_counts:selectedCounts, omitted_counts:omittedCounts })); return result;
}
async function invoke(native: (json: string)=>unknown,input: unknown,operation: "owner_render" | "owner_orientation"): Promise<RenderOwnerCurrentMemoryResult | SelectOwnerMemoryOrientationResult> {
  let c: Captured; try { c = captureOwnerMemoryInput(input,operation); } catch (e) { return failure(ownCode(e,"INVALID_REQUEST")); }
  let reply: unknown; try { reply = await native(c.json); } catch (e) { return failure(ownCode(e,"NATIVE_FAILURE")); }
  try {
    const parsed = parseOwnerReply(text(reply,WIRE)), r = plainData(parsed,["wireVersion","status","result","code"],["result","code"]);
    if (r.wireVersion !== 1) invalid();
    if (r.status === "error") { plainData(parsed,["wireVersion","status","code"]); if (!CODES.includes(r.code as typeof CODES[number])) invalid(); return failure(r.code as typeof CODES[number]); }
    plainData(parsed,["wireVersion","status","result"]);
    if (operation === "owner_render" && r.status === "owner_rendered") return Object.freeze({ wireVersion:1, status:"owner_rendered", result:rendering(r.result,c) });
    if (operation === "owner_orientation" && r.status === "owner_orientation") return Object.freeze({ wireVersion:1, status:"owner_orientation", result:orientation(r.result,c) });
    invalid();
  } catch { return failure("INVALID_REPLY"); }
}
export function renderOwnerCurrentMemory(native: (json: string)=>unknown,input: CapturedOwnerMemoryInput): Promise<RenderOwnerCurrentMemoryResult> { return invoke(native,input,"owner_render") as Promise<RenderOwnerCurrentMemoryResult>; }
export function selectOwnerMemoryOrientation(native: (json: string)=>unknown,input: CapturedOwnerMemoryInput & { readonly maxRecords: number; readonly maxTextBytes: number }): Promise<SelectOwnerMemoryOrientationResult> { return invoke(native,input,"owner_orientation") as Promise<SelectOwnerMemoryOrientationResult>; }

/** Canonical owner presentation accounting, shared by installed maintenance capture. */
export function expectedOwnerRenderingBytes(c: CapturedOwnerMemoryInput): number {
  let bytes = 0; for (const row of rows(c)) { bytes += Buffer.byteLength(row); fit(bytes); } return bytes;
}
export function expectedOwnerOrientation(c: CapturedOwnerMemoryInput, maxRecords: number, maxTextBytes: number) {
  const byId = new Map(c.bodies.map(b=>[b.header.id,b.record])), expected: PositionedOwnerRecord[] = []; let selectedTextBytes = 0;
  for (const p of [...c.snapshot.active].sort((a,b)=>-compareSource(a,b))) {
    if (expected.length === maxRecords) break;
    const n = Buffer.byteLength(byId.get(p.header.id)!.text); if (n <= maxTextBytes-selectedTextBytes) { selectedTextBytes += n; expected.push(p); }
  }
  expected.sort(compareOwnerPresentation);
  return { selected: expected, selectedTextBytes };
}
