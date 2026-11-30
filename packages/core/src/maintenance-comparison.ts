import { id, plainData, text } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { coreHeader } from "./exact-record-wire.ts";
import type { BoundRecord } from "./exact-record-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { coreJson, coreProposal, coreSnapshot, maintenanceProposalDigest, proposal } from "./membership-store-wire.ts";
import type { MaintenanceProposal, PositionedRecord } from "./membership-store-wire.ts";
import { captureMemoryInput, capturePositionedBody, comparePresentation, coreIdentity, failure, fit, identity, limit, ownCode } from "./memory-view.ts";
import type { CapturedMemoryIdentity, CapturedMemoryInput, MemoryViewFailure } from "./memory-view.ts";
import { digest, revision } from "./stage-store-wire.ts";
import type { SourcePosition } from "./stage-store-wire.ts";

export interface MaintenanceComparisonInput extends CapturedMemoryInput {
  readonly proposal: MaintenanceProposal; readonly supportBodies: readonly BoundRecord[]; readonly targetTokens: string;
}
/** Rust's canonical byte/hash computation is trusted. Correlation, inventory and
 * arithmetic checks do not independently prove these bytes or grant publication. */
export interface MemoryPressureSummary {
  readonly textSha256: string; readonly emittedBytes: number; readonly estimatedTokens: number; readonly selectedIds: readonly string[];
}
export interface MaintenancePressureComparison {
  readonly identity: CapturedMemoryIdentity; readonly proposalDigest: string; readonly targetTokens: string;
  readonly rendererVersion: "om-memory-jsonl-v1"; readonly estimatorVersion: "utf8-ceil-div4-v1";
  readonly before: MemoryPressureSummary; readonly hypotheticalAfter: MemoryPressureSummary;
  readonly beforeExcess: number; readonly afterExcess: number; readonly noWorse: boolean;
}
export type CompareMaintenanceResult = { readonly wireVersion: 1; readonly status: "compared"; readonly result: MaintenancePressureComparison } | MemoryViewFailure;
const CORE = 8 * 1024 * 1024, WIRE = 12 * 1024 * 1024, TOKENS = Math.ceil(CORE / 4);
const CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "CANNOT_FIT", "NATIVE_FAILURE"] as const;
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const coreBody = (b: BoundRecord) => ({ header: coreHeader(b.header), record: coreRecord(b.record) });
function compareEnd(a: SourcePosition, b: SourcePosition): number {
  for (const k of ["segment", "item", "message", "fragment"] as const) if (BigInt(a[k]) !== BigInt(b[k])) return BigInt(a[k]) < BigInt(b[k]) ? -1 : 1;
  return 0;
}
/** Only ordering metadata, never hypothetical rows, headers or a successor view. */
function inventories(c: CapturedMemoryInput, p: MaintenanceProposal): { before: readonly string[]; after: readonly string[] } {
  const active = new Map(c.snapshot.active.map(r => [r.header.id, r]));
  const coordinates = new Map(c.snapshot.active.map(r => [`${r.header.createdRevision}:${r.header.appendOrdinal}`, r.header.id]));
  const support = new Map(p.fullyRead.map(m => [m.record.header.id, m]));
  for (const m of p.fullyRead) {
    const r = m.record, existing = active.get(r.header.id), coordinate = `${r.header.createdRevision}:${r.header.appendOrdinal}`;
    if ((existing ? !same(existing, r) || m.state !== "active" : m.state === "active")
      || (coordinates.has(coordinate) && coordinates.get(coordinate) !== r.header.id)
      || (m.event !== null && (BigInt(m.event.revision) <= BigInt(c.snapshot.processingStart) || BigInt(m.event.revision) > BigInt(c.snapshot.viewVersion)))) invalid();
    coordinates.set(coordinate, r.header.id);
  }
  return comparisonInventories(c.snapshot.active, p, compareEnd, comparePresentation);
}
/** Origin-neutral ordering only. No rendering, scope coercion or successor view. */
export function comparisonInventories<P, R extends { readonly header: { readonly id: string; readonly kind: "observation" | "reflection" }; readonly bounds: { readonly end: P } }>(
  records: readonly R[], p: { readonly fullyRead: readonly { readonly record: R; readonly state: string }[]; readonly changes: MaintenanceProposal["changes"]; readonly additions: MaintenanceProposal["additions"]; readonly attempt: { readonly kind: "observation" | "reflection" } },
  compareEnd: (a: P, b: P) => number, comparePresentation: (a: R, b: R) => number,
): { before: readonly string[]; after: readonly string[] } {
  const active = new Map(records.map(r => [r.header.id, r])), support = new Map(p.fullyRead.map(m => [m.record.header.id, m]));
  type Row = { id: string; kind: "observation" | "reflection"; end: P; committed: R | null; ordinal: number };
  const row = (r: R): Row => ({ id: r.header.id, kind: r.header.kind, end: r.bounds.end, committed: r, ordinal: 0 });
  const current = new Map(records.map(r => [r.header.id, row(r)]));
  for (const ch of p.changes) {
    const m = support.get(ch.recordId); if (!m) invalid();
    if (ch.action.action === "remove") { if (m.state !== "active" || !current.delete(ch.recordId)) invalid(); }
    else { if ((m.state !== "removed" && m.state !== "archived_by_reset") || current.has(ch.recordId)) invalid(); current.set(ch.recordId, row(m.record)); }
  }
  for (const [ordinal, r] of p.additions.entries()) {
    if (active.has(r.id) || support.has(r.id) || current.has(r.id)) invalid();
    const parents = r.derivation.kind === "consolidated_observation" ? r.derivation.observationIds : r.derivation.kind === "consolidated_reflection" ? r.derivation.reflectionIds : [];
    let end: P | null = null;
    for (const id of parents) { const m = support.get(id); if (!m) invalid(); if (end === null || compareEnd(end, m.record.bounds.end) < 0) end = m.record.bounds.end; }
    if (end === null) invalid();
    current.set(r.id, { id: r.id, kind: p.attempt.kind, end, committed: null, ordinal });
  }
  if (current.size > 4096) throw Error("CANNOT_FIT");
  const after = [...current.values()].sort((a, b) => {
    if (a.kind !== b.kind) return a.kind === "observation" ? -1 : 1;
    const end = compareEnd(a.end, b.end); if (end) return end;
    if (a.committed && b.committed) return comparePresentation(a.committed, b.committed);
    if (a.committed || b.committed) return a.committed ? -1 : 1;
    return a.ordinal - b.ordinal;
  }).map(r => r.id);
  return { before: Object.freeze([...records].sort(comparePresentation).map(r => r.header.id)), after: Object.freeze(after) };
}
function capture(input: unknown) {
  const r = plainData(input, ["snapshot", "bodies", "proposal", "supportBodies", "targetTokens"]);
  const c = captureMemoryInput({ snapshot: r.snapshot, bodies: r.bodies });
  const p = proposal(r.proposal, c.snapshot.scope), targetTokens = revision(r.targetTokens, true);
  if (!same(p.snapshot, c.snapshot)) invalid();
  const expected = new Map(p.fullyRead.map(m => [m.record.header.id, m.record])), supplied = array(r.supportBodies, 128);
  if (supplied.length !== expected.size) invalid();
  // The exact core tuple includes repeated snapshots and bodies. Charge fixed
  // pieces once, then each support plus its comma before retaining it.
  let used = Buffer.byteLength(`[${coreJson({ snapshot: coreSnapshot(c.snapshot), bodies: c.bodies.map(coreBody) })},${coreJson(coreProposal(p))},[],${targetTokens}]`);
  fit(used); const seen = new Set<string>();
  const supportBodies = Object.freeze(supplied.map(v => {
    const raw = plainData(v, ["header", "record"]), h = plainData(raw.header, ["scope", "id", "kind", "createdRevision", "appendOrdinal", "admittedClassification", "payloadDigest"]);
    const record = expected.get(id(h.id)); if (!record || seen.has(record.header.id)) invalid();
    const b = capturePositionedBody(v, c.snapshot, record);
    used += Buffer.byteLength(coreJson(coreBody(b))) + Number(seen.size > 0); fit(used); seen.add(record.header.id); return b;
  }));
  const order = inventories(c, p), proposalDigest = maintenanceProposalDigest(p);
  const json = JSON.stringify({ wireVersion: 1, operation: "compare_maintenance", scope: c.snapshot.scope, ...c, proposal: p, supportBodies, targetTokens });
  fit(Buffer.byteLength(json), WIRE);
  return { ...c, proposal: p, targetTokens, proposalDigest, order, json };
}
export function comparisonSummary(value: unknown, expected: readonly string[]): MemoryPressureSummary {
  const s = plainData(value, ["textSha256", "emittedBytes", "estimatedTokens", "selectedIds"]);
  const textSha256 = digest(s.textSha256), emittedBytes = limit(s.emittedBytes, CORE), estimatedTokens = limit(s.estimatedTokens, TOKENS);
  const selectedIds = Object.freeze(array(s.selectedIds, 4096).map(id));
  if (!same(selectedIds, expected) || estimatedTokens !== Math.ceil(emittedBytes / 4)) invalid();
  return Object.freeze({ textSha256, emittedBytes, estimatedTokens, selectedIds });
}
export function corePressureSummary(s: MemoryPressureSummary) { return { text_sha256:s.textSha256, emitted_bytes:s.emittedBytes, estimated_tokens:s.estimatedTokens, selected_ids:s.selectedIds }; }
function result(value: unknown, c: ReturnType<typeof capture>): MaintenancePressureComparison {
  const r = plainData(value, ["identity", "proposalDigest", "targetTokens", "rendererVersion", "estimatorVersion", "before", "hypotheticalAfter", "beforeExcess", "afterExcess", "noWorse"]);
  const bound = identity(r.identity, c.snapshot);
  if (r.proposalDigest !== c.proposalDigest || r.targetTokens !== c.targetTokens || r.rendererVersion !== "om-memory-jsonl-v1" || r.estimatorVersion !== "utf8-ceil-div4-v1") invalid();
  const before = comparisonSummary(r.before, c.order.before), hypotheticalAfter = comparisonSummary(r.hypotheticalAfter, c.order.after);
  const excess = (n: number) => Number(BigInt(n) > BigInt(c.targetTokens) ? BigInt(n) - BigInt(c.targetTokens) : 0n);
  const beforeExcess = limit(r.beforeExcess, TOKENS), afterExcess = limit(r.afterExcess, TOKENS);
  if (beforeExcess !== excess(before.estimatedTokens) || afterExcess !== excess(hypotheticalAfter.estimatedTokens) || r.noWorse !== (afterExcess <= beforeExcess)
    || (!c.proposal.additions.length && !c.proposal.changes.length && !same(before, hypotheticalAfter))) invalid();
  const result = Object.freeze({ identity: bound, proposalDigest: c.proposalDigest, targetTokens: c.targetTokens, rendererVersion: r.rendererVersion, estimatorVersion: r.estimatorVersion, before, hypotheticalAfter, beforeExcess, afterExcess, noWorse: r.noWorse });
  fit(Buffer.byteLength(coreJson({ identity: coreIdentity(bound), proposal_digest: result.proposalDigest, target_tokens: (JSON as typeof JSON & { rawJSON(s: string): unknown }).rawJSON(result.targetTokens), renderer_version: result.rendererVersion, estimator_version: result.estimatorVersion, before: corePressureSummary(before), after: corePressureSummary(hypotheticalAfter), before_excess: beforeExcess, after_excess: afterExcess, no_worse: result.noWorse })));
  return result;
}
export async function compareMaintenance(native: (json: string) => unknown, input: MaintenanceComparisonInput): Promise<CompareMaintenanceResult> {
  let captured: ReturnType<typeof capture>;
  try { captured = capture(input); } catch (e) { return failure(ownCode(e, "INVALID_REQUEST")); }
  let reply: unknown;
  try { reply = await native(captured.json); } catch (e) { return failure(ownCode(e, "NATIVE_FAILURE")); }
  try {
    const parsed: unknown = JSON.parse(text(reply, WIRE)), r = plainData(parsed, ["wireVersion", "status", "result", "code"], ["result", "code"]);
    if (r.wireVersion !== 1) invalid();
    if (r.status === "error") { plainData(parsed, ["wireVersion", "status", "code"]); if (!CODES.includes(r.code as typeof CODES[number])) invalid(); return failure(r.code as typeof CODES[number]); }
    plainData(parsed, ["wireVersion", "status", "result"]); if (r.status !== "compared") invalid();
    return Object.freeze({ wireVersion: 1, status: "compared", result: result(r.result, captured) });
  } catch { return failure("INVALID_REPLY"); }
}
