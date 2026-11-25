// Protected structural persistence. No pressure, semantic or publication permission.
import { id, plainData } from "./admission-wire.ts";
import { array, invalid, same } from "./recording-wire.ts";
import { memoryOwner } from "./installed-intake-wire.ts";
import { ownerHeader, coreOwnerHeader } from "./installed-stage-wire.ts";
import type { OwnerRecordHeader } from "./installed-stage-wire.ts";
import { ownerSnapshot, ownerSnapshotDigest } from "./owner-memory-wire.ts";
import type { OwnerActiveMemorySnapshot } from "./owner-memory-wire.ts";
import { ownerAttempt, ownerMembership, ownerProposal, coreOwnerMembership } from "./owner-maintenance-wire.ts";
import type { OwnerMaintenanceAttempt, OwnerRecordMembership, OwnerMaintenanceProposal } from "./owner-maintenance-wire.ts";
import { ownerMaintenanceComparisonDigest } from "./owner-maintenance-comparison.ts";
import { ownerMemoryIdentity } from "./owner-memory-view.ts";
import { change, coreChange } from "./membership-store-wire.ts";
import type { MaintenanceIdentity, MaintenanceKind, MaintenanceOutcome, MembershipChange } from "./membership-store-wire.ts";
import { digest, revision } from "./stage-store-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import type { ScopedStoreRequest, RuntimeScope } from "./runtime-store-wire.ts";
export interface OwnerMaintenanceProgress { readonly attempt: OwnerMaintenanceAttempt; readonly outcome: MaintenanceOutcome; readonly batchId: string | null }
export interface OwnerMaintenanceBatch { readonly batchId: string; readonly digest: string; readonly attempt: OwnerMaintenanceAttempt; readonly beforeVersion: string; readonly afterVersion: string; readonly committedRevision: string; readonly addedIds: readonly string[]; readonly changes: readonly MembershipChange[]; readonly outcome: "completed" | "no_progress" }
interface OwnerWindowRequest extends ScopedStoreRequest { owner: OwnerActiveMemorySnapshot["owner"]; window: string }
export interface ReadOwnerMembershipsRequest extends OwnerWindowRequest { cut: string; headers: readonly OwnerRecordHeader[] }
export interface BeginOwnerMaintenanceRequest extends ScopedStoreRequest { snapshot: OwnerActiveMemorySnapshot; kind: MaintenanceKind; attemptId: string; identity: MaintenanceIdentity }
export interface ReadOwnerMaintenanceAttemptRequest extends OwnerWindowRequest { kind: MaintenanceKind; attemptId: string }
export interface FailOwnerMaintenanceRequest extends ScopedStoreRequest { attempt: OwnerMaintenanceAttempt }
export interface PublishOwnerMaintenanceRequest extends ScopedStoreRequest { proposal: OwnerMaintenanceProposal; expectedComparedDigest: string }
export interface ReadOwnerMaintenanceBatchRequest extends OwnerWindowRequest { batchId: string; expectedDigest: string }
export const OWNER_MAINTENANCE_OPERATIONS = ["read_owner_memberships","begin_owner_maintenance","read_owner_maintenance_attempt","fail_owner_maintenance","publish_owner_maintenance","read_owner_maintenance_batch"] as const;
export type OwnerMaintenanceOperation = typeof OWNER_MAINTENANCE_OPERATIONS[number];
export type OwnerMaintenanceReply = readonly OwnerRecordMembership[] | OwnerMaintenanceAttempt | OwnerMaintenanceProgress | OwnerMaintenanceBatch | null;
type Data = Record<string,unknown>;
const equal = (a: unknown,b: unknown) => { if (!same(a,b)) invalid(); };
function budget() { let used = 0; return (v: unknown) => { used += Buffer.byteLength(historicalCoreJson(v)); if (used > 8*1024*1024) invalid(); }; }
function kind(v: unknown): MaintenanceKind { if (v !== "observation" && v !== "reflection") invalid(); return v; }
function identity(v: unknown): MaintenanceIdentity {
  const i = plainData(v,["pressure","target","renderer","estimator","policy","operatorRetry"]), pressure = revision(i.pressure,true), target = revision(i.target,true);
  if (BigInt(target) > BigInt(pressure) || i.operatorRetry !== null) invalid();
  return Object.freeze({ pressure,target,renderer:id(i.renderer),estimator:id(i.estimator),policy:id(i.policy),operatorRetry:null });
}
export function ownerMaintenanceRequestFields(op: OwnerMaintenanceOperation): readonly string[] {
  switch(op) {
    case "read_owner_memberships": return ["owner","window","cut","headers"];
    case "begin_owner_maintenance": return ["snapshot","kind","attemptId","identity"];
    case "read_owner_maintenance_attempt": return ["owner","window","kind","attemptId"];
    case "fail_owner_maintenance": return ["attempt"];
    case "publish_owner_maintenance": return ["proposal","expectedComparedDigest"];
    case "read_owner_maintenance_batch": return ["owner","window","batchId","expectedDigest"];
  }
}
export function captureOwnerMaintenanceCommand(op: OwnerMaintenanceOperation,r: Data,s: RuntimeScope): Data {
  if (op === "begin_owner_maintenance") return { snapshot:ownerSnapshot(r.snapshot,s),kind:kind(r.kind),attemptId:id(r.attemptId),identity:identity(r.identity) };
  if (op === "fail_owner_maintenance") return { attempt:ownerAttempt(r.attempt,s) };
  if (op === "publish_owner_maintenance") {
    const p = plainData(r.proposal,["attempt","snapshot","batchId","fullyRead","additions","changes"]), snapshot = ownerSnapshot(p.snapshot,s);
    return { proposal:ownerProposal(r.proposal,snapshot,budget()),expectedComparedDigest:digest(r.expectedComparedDigest) };
  }
  const owner = memoryOwner(r.owner,s), window = revision(r.window,true);
  if (op === "read_owner_maintenance_attempt") return { owner,window,kind:kind(r.kind),attemptId:id(r.attemptId) };
  if (op === "read_owner_maintenance_batch") return { owner,window,batchId:id(r.batchId),expectedDigest:digest(r.expectedDigest) };
  const charge = budget(), seen = new Set<string>();
  const headers = Object.freeze(array(r.headers,128).map(v=>{ const h = ownerHeader(v,owner); charge(coreOwnerHeader(h)); if (seen.has(h.id)) invalid(); seen.add(h.id); return h; }));
  return { owner,window,cut:revision(r.cut),headers };
}
function progress(v: unknown,s: RuntimeScope): OwnerMaintenanceProgress {
  const p = plainData(v,["attempt","outcome","batchId"]), attempt = ownerAttempt(p.attempt,s), batchId = p.batchId === null ? null : id(p.batchId);
  if (p.outcome !== "started" && p.outcome !== "failed" && p.outcome !== "completed" && p.outcome !== "no_progress") invalid();
  if ((p.outcome === "completed" || p.outcome === "no_progress") !== (batchId !== null)) invalid();
  return Object.freeze({ attempt,outcome:p.outcome,batchId });
}
function batch(v: unknown,s: RuntimeScope): OwnerMaintenanceBatch {
  const b = plainData(v,["batchId","digest","attempt","beforeVersion","afterVersion","committedRevision","addedIds","changes","outcome"]), attempt = ownerAttempt(b.attempt,s);
  const addedIds = Object.freeze(array(b.addedIds,64).map(id)); if (new Set(addedIds).size !== addedIds.length) invalid();
  const charge = budget(), seen = new Set<string>(), changes = Object.freeze(array(b.changes,64).map(v=>{ const c = change(v); charge(coreChange(c)); if (seen.has(c.recordId) || addedIds.includes(c.recordId)) invalid(); seen.add(c.recordId); return c; }));
  const beforeVersion = revision(b.beforeVersion), afterVersion = revision(b.afterVersion), committedRevision = revision(b.committedRevision,true), empty = !addedIds.length && !changes.length;
  if (beforeVersion !== attempt.viewVersion || BigInt(committedRevision) <= BigInt(attempt.cut) || (empty ? b.outcome !== "no_progress" || afterVersion !== beforeVersion : b.outcome !== "completed" || afterVersion !== committedRevision)) invalid();
  return Object.freeze({ batchId:id(b.batchId),digest:digest(b.digest),attempt,beforeVersion,afterVersion,committedRevision,addedIds,changes,outcome:b.outcome as "completed" | "no_progress" });
}
export function validateOwnerMaintenanceReply(op: OwnerMaintenanceOperation,v: unknown,c: Data,s: RuntimeScope): OwnerMaintenanceReply {
  if (op === "read_owner_memberships") {
    const headers = c.headers as readonly OwnerRecordHeader[], values = array(v,128), charge = budget(); if (values.length !== headers.length) invalid();
    return Object.freeze(values.map((v,i)=>{ const m = ownerMembership(v,c.owner as OwnerWindowRequest["owner"],c.window as string,c.cut as string); equal(m.record.header,headers[i]); charge(coreOwnerMembership(m)); return m; }));
  }
  if (op === "begin_owner_maintenance") {
    const a = ownerAttempt(v,s), snapshot = c.snapshot as OwnerActiveMemorySnapshot;
    if (a.kind !== c.kind || a.id !== c.attemptId || a.window !== snapshot.window || a.cut !== snapshot.cut || a.viewVersion !== snapshot.viewVersion || a.snapshotDigest !== ownerSnapshotDigest(snapshot)) invalid(); equal(a.owner,snapshot.owner); return a;
  }
  if (op === "fail_owner_maintenance" || op === "read_owner_maintenance_attempt") {
    if (v === null && op === "read_owner_maintenance_attempt") return null;
    const p = progress(v,s);
    if (op === "fail_owner_maintenance") { equal(p.attempt,c.attempt); if (p.outcome !== "failed" || p.batchId !== null) invalid(); }
    else { equal(p.attempt.owner,c.owner); if (p.attempt.window !== c.window || p.attempt.kind !== c.kind || p.attempt.id !== c.attemptId) invalid(); }
    return p;
  }
  if (v === null && op === "read_owner_maintenance_batch") return null;
  const b = batch(v,s);
  if (op === "read_owner_maintenance_batch") { equal(b.attempt.owner,c.owner); if (b.attempt.window !== c.window || b.batchId !== c.batchId || b.digest !== c.expectedDigest) invalid(); }
  else {
    const p = c.proposal as OwnerMaintenanceProposal, snapshot = p.snapshot;
    const identity = ownerMemoryIdentity({ owner:snapshot.owner,window:snapshot.window,cut:snapshot.cut,viewVersion:snapshot.viewVersion,snapshotDigest:p.attempt.snapshotDigest },snapshot);
    equal(b.attempt,p.attempt); equal(b.addedIds,p.additions.map(r=>r.id)); equal(b.changes,p.changes);
    if (b.batchId !== p.batchId || b.digest !== c.expectedComparedDigest || b.digest !== ownerMaintenanceComparisonDigest(identity,p)) invalid();
  }
  return b;
}
