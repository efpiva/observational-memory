// Private structural owner proposal codec. No publication or eligibility authority.
import { id, plainData } from "./admission-wire.ts";
import { array, invalid, same } from "./recording-wire.ts";
import { memoryOwner } from "./installed-intake-wire.ts";
import { coreOwner } from "./installed-stage-wire.ts";
import { coreRecord, memoryRecord } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import { membershipEvent, coreMembershipEvent, change, coreChange } from "./membership-store-wire.ts";
import type { MembershipEvent, MembershipChange, MaintenanceKind } from "./membership-store-wire.ts";
import { ownerPositioned, ownerSnapshot, ownerSnapshotDigest, coreOwnerPositioned, coreOwnerSnapshot } from "./owner-memory-wire.ts";
import type { OwnerActiveMemorySnapshot, PositionedOwnerRecord } from "./owner-memory-wire.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
import { digest, revision } from "./stage-store-wire.ts";
import { fit } from "./memory-view.ts";
export interface OwnerMaintenanceAttempt { readonly owner: OwnerActiveMemorySnapshot["owner"]; readonly window: string; readonly kind: MaintenanceKind; readonly id: string; readonly revision: string; readonly triggerDigest: string; readonly snapshotDigest: string; readonly viewVersion: string; readonly cut: string }
export interface OwnerRecordMembership { readonly record: PositionedOwnerRecord; readonly state: "active" | "removed" | "archived_by_reset" | "not_yet_in_window"; readonly event: MembershipEvent | null }
export interface OwnerMaintenanceProposal { readonly attempt: OwnerMaintenanceAttempt; readonly snapshot: OwnerActiveMemorySnapshot; readonly batchId: string; readonly fullyRead: readonly OwnerRecordMembership[]; readonly additions: readonly MemoryRecord[]; readonly changes: readonly MembershipChange[] }
export function coreOwnerAttempt(a: OwnerMaintenanceAttempt) { return { owner:coreOwner(a.owner), window:numeric(a.window), kind:a.kind === "observation" ? "Observation" : "Reflection", id:a.id, revision:numeric(a.revision), trigger_digest:a.triggerDigest, snapshot_digest:a.snapshotDigest, view_version:numeric(a.viewVersion), cut:numeric(a.cut) }; }
export function coreOwnerMembership(m: OwnerRecordMembership) { return { record:coreOwnerPositioned(m.record), state:{ state:m.state }, event:m.event === null ? null : coreMembershipEvent(m.event,numeric) }; }
export function coreOwnerProposal(p: OwnerMaintenanceProposal) { return { attempt:coreOwnerAttempt(p.attempt), snapshot:coreOwnerSnapshot(p.snapshot), batch_id:p.batchId, fully_read:p.fullyRead.map(coreOwnerMembership), additions:p.additions.map(coreRecord), changes:p.changes.map(coreChange) }; }
export function ownerAttempt(v: unknown, owner: OwnerActiveMemorySnapshot["owner"]): OwnerMaintenanceAttempt {
  const a = plainData(v,["owner","window","kind","id","revision","triggerDigest","snapshotDigest","viewVersion","cut"]);
  if (a.kind !== "observation" && a.kind !== "reflection") invalid();
  const result = Object.freeze({ owner:memoryOwner(a.owner,owner), window:revision(a.window,true), kind:a.kind, id:id(a.id), revision:revision(a.revision,true), triggerDigest:digest(a.triggerDigest), snapshotDigest:digest(a.snapshotDigest), viewVersion:revision(a.viewVersion), cut:revision(a.cut) });
  if (BigInt(result.viewVersion) > BigInt(result.cut)) invalid(); return result;
}
export function ownerMembership(v: unknown, owner: OwnerActiveMemorySnapshot["owner"], window: string, cut: string, eventCut = cut): OwnerRecordMembership {
  const m = plainData(v,["record","state","event"]), record = ownerPositioned(m.record,owner), h = record.header;
  const future = BigInt(h.birthWindow) > BigInt(window) || BigInt(h.createdRevision) > BigInt(cut);
  let event: MembershipEvent | null = null;
  if (m.event !== null) {
    event = membershipEvent(m.event);
    if (future || BigInt(event.revision) <= BigInt(h.createdRevision) || BigInt(event.revision) > BigInt(eventCut)) invalid();
  }
  const state = future ? "not_yet_in_window" : event === null ? (h.birthWindow === window ? "active" : "archived_by_reset") : event.action.action === "restore" ? "active" : "removed";
  if (m.state !== state) invalid(); return Object.freeze({ record,state,event });
}
/** Charge each bounded piece before retaining the next one, including repeated snapshot. */
export function ownerProposal(v: unknown, captured: OwnerActiveMemorySnapshot, charge: (v: unknown) => void): OwnerMaintenanceProposal {
  const p = plainData(v,["attempt","snapshot","batchId","fullyRead","additions","changes"]), attempt = ownerAttempt(p.attempt,captured.owner);
  charge(coreOwnerAttempt(attempt));
  const snapshot = ownerSnapshot(p.snapshot,captured.owner); charge(coreOwnerSnapshot(snapshot));
  if (!same(snapshot,captured) || attempt.window !== captured.window || attempt.cut !== captured.cut || attempt.viewVersion !== captured.viewVersion || attempt.snapshotDigest !== ownerSnapshotDigest(captured)) invalid();
  const seen = new Set<string>();
  const fullyRead = Object.freeze(array(p.fullyRead,128).map(v => {
    const result = ownerMembership(v,captured.owner,captured.window,captured.cut,captured.viewVersion), h = result.record.header;
    if (h.kind !== attempt.kind || result.state === "not_yet_in_window" || seen.has(h.id)) invalid();
    charge(coreOwnerMembership(result)); seen.add(h.id); return result;
  }));
  let textBytes = 0, recordBytes = 0; const added = new Set<string>();
  const additions = Object.freeze(array(p.additions,64).map(v => {
    const r = memoryRecord(v), core = coreRecord(r); charge(core); textBytes += Buffer.byteLength(r.text); recordBytes += Buffer.byteLength(historicalCoreJson(core));
    fit(textBytes,65536); fit(recordBytes,512*1024);
    if (r.derivation.kind !== `consolidated_${attempt.kind}` || seen.has(r.id) || added.has(r.id)) invalid();
    const parents = r.derivation.kind === "consolidated_observation" ? r.derivation.observationIds : r.derivation.kind === "consolidated_reflection" ? r.derivation.reflectionIds : [];
    if (parents.length < 2 || parents.some(id=>!seen.has(id))) invalid(); added.add(r.id); return r;
  }));
  const changed = new Set<string>();
  const changes = Object.freeze(array(p.changes,64).map(v=>{ const c = change(v); charge(coreChange(c)); if (!seen.has(c.recordId) || changed.has(c.recordId) || (c.action.action === "remove" && c.action.replacements.some(id=>!seen.has(id)&&!added.has(id)))) invalid(); changed.add(c.recordId); return c; }));
  const result = Object.freeze({ attempt,snapshot,batchId:id(p.batchId),fullyRead,additions,changes });
  fit(Buffer.byteLength(historicalCoreJson(coreOwnerProposal(result)))); return result;
}
