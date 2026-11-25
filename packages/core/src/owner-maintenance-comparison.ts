// Private pure comparison transport. Native Rust owns canonical rendered bytes.
import { createHash } from "node:crypto";
import { id, plainData, text } from "./admission-wire.ts";
import { array, invalid, same } from "./recording-wire.ts";
import { captureOwnerBody, coreOwnerHeader } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord } from "./installed-stage-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { captureOwnerMemoryInput, compareOwnerPresentation, coreOwnerMemoryIdentity, ownerMemoryIdentity } from "./owner-memory-view.ts";
import type { CapturedOwnerMemoryInput, CapturedOwnerMemoryIdentity } from "./owner-memory-view.ts";
import { compareOwnerPosition, coreOwnerSnapshot, parseOwnerReply } from "./owner-memory-wire.ts";
import { coreOwnerProposal, ownerProposal } from "./owner-maintenance-wire.ts";
import type { OwnerMaintenanceProposal } from "./owner-maintenance-wire.ts";
import { comparisonInventories, comparisonSummary, corePressureSummary } from "./maintenance-comparison.ts";
import type { MaintenancePressureComparison } from "./maintenance-comparison.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
import { failure, fit, limit, ownCode } from "./memory-view.ts";
import type { MemoryViewFailure } from "./memory-view.ts";
import { revision } from "./stage-store-wire.ts";
export interface OwnerMaintenanceComparisonInput extends CapturedOwnerMemoryInput { readonly proposal: OwnerMaintenanceProposal; readonly supportBodies: readonly BoundOwnerRecord[]; readonly targetTokens: string }
/** Native byte/hash computation is trusted. Correlation and arithmetic neither
 * independently verify opaque rendered bytes nor grant publication authority. */
export interface OwnerMaintenancePressureComparison extends Omit<MaintenancePressureComparison,"identity" | "rendererVersion"> { readonly identity: CapturedOwnerMemoryIdentity; readonly rendererVersion: "om-owner-memory-jsonl-v1" }
export type CompareOwnerMaintenanceResult = { readonly wireVersion: 1; readonly status: "owner_compared"; readonly result: OwnerMaintenancePressureComparison } | MemoryViewFailure;
const WIRE = 12*1024*1024, TOKENS = 2*1024*1024;
const CODES = ["INVALID_REQUEST","INCOMPATIBLE_WIRE","CANNOT_FIT","NATIVE_FAILURE"] as const;
const coreBody = (b: BoundOwnerRecord) => ({ header:coreOwnerHeader(b.header),record:coreRecord(b.record) });
/** Exact finalized proposal commitment. Not an eligibility or publication receipt. */
export function ownerMaintenanceComparisonDigest(identity: CapturedOwnerMemoryIdentity, p: OwnerMaintenanceProposal): string {
  return createHash("sha256").update("om-owner-maintenance-comparison-proposal-v1\0").update(historicalCoreJson([coreOwnerMemoryIdentity(identity),coreOwnerProposal(p)])).digest("hex");
}
/** Internal shared capture for finalized proposals; not a new bridge operation. */
export function captureOwnerMaintenanceComparison(input: unknown) {
  const r = plainData(input,["snapshot","bodies","proposal","supportBodies","targetTokens"]), c = captureOwnerMemoryInput({ snapshot:r.snapshot,bodies:r.bodies },"owner_render",false), targetTokens = revision(r.targetTokens,true);
  // Exact tuple size includes both full inventories. Start before capturing support.
  const inputCore = { snapshot:coreOwnerSnapshot(c.snapshot),bodies:c.bodies.map(coreBody) };
  let used = Buffer.byteLength(historicalCoreJson([inputCore,null,[],numeric(targetTokens)])) - 4;
  // Lower-bound work accounting excludes proposal keys until the exact check.
  const charge = (v: unknown) => { used += Buffer.byteLength(historicalCoreJson(v)); fit(used); }; fit(used);
  const proposal = ownerProposal(r.proposal,c.snapshot,charge);
  used = Buffer.byteLength(historicalCoreJson([inputCore,coreOwnerProposal(proposal),[],numeric(targetTokens)])); fit(used);
  const current = new Map(c.snapshot.active.map(p=>[p.header.id,p])), coordinates = new Map(c.snapshot.active.map(p=>[`${p.header.createdRevision}:${p.header.appendOrdinal}`,p.header.id]));
  for (const m of proposal.fullyRead) {
    const h = m.record.header, existing = current.get(h.id), coordinate = `${h.createdRevision}:${h.appendOrdinal}`;
    if ((existing ? !same(existing,m.record) || m.state !== "active" : m.state === "active") || (coordinates.has(coordinate) && coordinates.get(coordinate) !== h.id)) invalid(); coordinates.set(coordinate,h.id);
  }
  const expected = new Map(proposal.fullyRead.map(m=>[m.record.header.id,m.record])), supplied = array(r.supportBodies,128), seen = new Set<string>();
  if (supplied.length !== expected.size) invalid();
  const activeBodies = new Map(c.bodies.map(b=>[b.header.id,b]));
  const supportBodies = Object.freeze(supplied.map(v=>{
    const b = plainData(v,["header","record"]), h = plainData(b.header,["owner","birthWindow","createdAtMs","id","kind","createdRevision","appendOrdinal","admittedClassification","payloadDigest","lineage","integrityDigest"]), p = expected.get(id(h.id));
    if (!p || seen.has(p.header.id)) invalid(); const result = captureOwnerBody(v,p.header); used += Buffer.byteLength(historicalCoreJson(coreBody(result))) + Number(seen.size > 0); fit(used);
    const kind = result.record.derivation.kind;
    if ((p.origin === "observer" && kind !== "observation") || (p.origin === "reflector" && kind !== "reflection") || (p.origin === "maintenance" && kind !== "consolidated_observation" && kind !== "consolidated_reflection")) invalid();
    const existing = activeBodies.get(p.header.id); if (existing && !same(existing,result)) invalid();
    seen.add(p.header.id); return result;
  }));
  // Exact tuple accounting is complete before request serialization.
  const order = comparisonInventories(c.snapshot.active,proposal,compareOwnerPosition,compareOwnerPresentation);
  const identity = ownerMemoryIdentity({ owner:c.snapshot.owner,window:c.snapshot.window,cut:c.snapshot.cut,viewVersion:c.snapshot.viewVersion,snapshotDigest:proposal.attempt.snapshotDigest },c.snapshot), proposalDigest = ownerMaintenanceComparisonDigest(identity,proposal);
  const json = JSON.stringify({ wireVersion:1,operation:"compare_owner_maintenance",snapshot:c.snapshot,bodies:c.bodies,proposal,supportBodies,targetTokens }); fit(Buffer.byteLength(json),WIRE);
  return { identity,proposalDigest,proposal,targetTokens,order,json,
    input:Object.freeze({snapshot:c.snapshot,bodies:c.bodies,proposal,supportBodies,targetTokens}) };
}
export async function compareOwnerMaintenance(native: (json: string)=>unknown, input: OwnerMaintenanceComparisonInput): Promise<CompareOwnerMaintenanceResult> {
  let c: ReturnType<typeof captureOwnerMaintenanceComparison>; try { c = captureOwnerMaintenanceComparison(input); } catch (e) { return failure(ownCode(e,"INVALID_REQUEST")); }
  let reply: unknown; try { reply = await native(c.json); } catch (e) { return failure(ownCode(e,"NATIVE_FAILURE")); }
  return validateOwnerMaintenanceComparisonReply(reply,c);
}
/** The existing strict result codec, also used after a checked binding call. */
export function validateOwnerMaintenanceComparisonReply(reply: unknown,c: ReturnType<typeof captureOwnerMaintenanceComparison>): CompareOwnerMaintenanceResult {
  try {
    const parsed = parseOwnerReply(text(reply,WIRE)), envelope = plainData(parsed,["wireVersion","status","result","code"],["result","code"]);
    if (envelope.wireVersion !== 1) invalid();
    if (envelope.status === "error") { plainData(parsed,["wireVersion","status","code"]); if (!CODES.includes(envelope.code as typeof CODES[number])) invalid(); return failure(envelope.code as typeof CODES[number]); }
    plainData(parsed,["wireVersion","status","result"]); if (envelope.status !== "owner_compared") invalid();
    const r = plainData(envelope.result,["identity","proposalDigest","targetTokens","rendererVersion","estimatorVersion","before","hypotheticalAfter","beforeExcess","afterExcess","noWorse"]);
    if (!same(ownerMemoryIdentity(r.identity,c.proposal.snapshot),c.identity) || r.proposalDigest !== c.proposalDigest || r.targetTokens !== c.targetTokens || r.rendererVersion !== "om-owner-memory-jsonl-v1" || r.estimatorVersion !== "utf8-ceil-div4-v1") invalid();
    const before = comparisonSummary(r.before,c.order.before), hypotheticalAfter = comparisonSummary(r.hypotheticalAfter,c.order.after), beforeExcess = limit(r.beforeExcess,TOKENS), afterExcess = limit(r.afterExcess,TOKENS);
    const excess = (n: number) => Number(BigInt(n) > BigInt(c.targetTokens) ? BigInt(n)-BigInt(c.targetTokens) : 0n);
    if (beforeExcess !== excess(before.estimatedTokens) || afterExcess !== excess(hypotheticalAfter.estimatedTokens) || r.noWorse !== (afterExcess <= beforeExcess) || (!c.proposal.additions.length && !c.proposal.changes.length && !same(before,hypotheticalAfter))) invalid();
    fit(Buffer.byteLength(historicalCoreJson({ identity:coreOwnerMemoryIdentity(c.identity),proposal_digest:c.proposalDigest,target_tokens:numeric(c.targetTokens),renderer_version:r.rendererVersion,estimator_version:r.estimatorVersion,before:corePressureSummary(before),after:corePressureSummary(hypotheticalAfter),before_excess:beforeExcess,after_excess:afterExcess,no_worse:r.noWorse })));
    return Object.freeze({ wireVersion:1,status:"owner_compared",result:Object.freeze({ identity:c.identity,proposalDigest:c.proposalDigest,targetTokens:c.targetTokens,rendererVersion:r.rendererVersion,estimatorVersion:r.estimatorVersion,before,hypotheticalAfter,beforeExcess,afterExcess,noWorse:r.noWorse }) });
  } catch { return failure("INVALID_REPLY"); }
}
