// Compact invocation-local correspondence, never a delivery or publication receipt.
import { isDeepStrictEqual as same } from "node:util";
import { createHash } from "node:crypto";
import { id, plainData, text } from "./admission-wire.ts";
import { array, invalid, terminal, RECORDING_BYTES, validateRecordingError } from "./recording-wire.ts";
import type { PreflightResult, RecorderFailure, RecorderTerminal } from "./recording-wire.ts";
import { validateMaintenanceDraft, validateMaintenanceReply } from "./maintenance-recording-wire.ts";
import type { MaintenanceAdditionFor, MaintenanceChangeFor, MaintenanceSubmitResult } from "./maintenance-recording-wire.ts";
import type { CapturedOwnerMemoryIdentity } from "./owner-memory-view.ts";
import { coreOwnerMemoryIdentity } from "./owner-memory-view.ts";
import type { PositionedOwnerRecord } from "./owner-memory-wire.ts";
import { ownerMembership, coreOwnerMembership } from "./owner-maintenance-wire.ts";
import type { OwnerRecordMembership } from "./owner-maintenance-wire.ts";
import { captureOwnerBody, coreOwnerHeader } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord } from "./installed-stage-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { coreMembershipEvent } from "./membership-store-wire.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
import { fit } from "./memory-view.ts";
import { canonicalReply } from "./owner-reflector-wire.ts";
export const OWNER_MAINTENANCE_INPUT_BYTES = 12 * 1024 * 1024;
export interface OwnerMaintenanceBinding { readonly identity: CapturedOwnerMemoryIdentity; readonly recordKind: "observation" | "reflection" }
export interface OwnerFullReadReference {
  readonly id: string; readonly recordKind: "observation" | "reflection"; readonly birthWindow: string; readonly createdRevision: string; readonly appendOrdinal: string;
  readonly integrityDigest: string; readonly positionDigest: string; readonly membershipEventDigest: string | null; readonly state: "active" | "removed" | "archived_by_reset";
}
/** Trusted exact reads only. Identity is injected from the constructor, not accepted from caller/model arguments. */
export interface OwnerFullReadInput { readonly membership: OwnerRecordMembership; readonly body: BoundOwnerRecord }
type Bound = { readonly wireVersion: 3; readonly stage: "installed_maintenance"; readonly binding: OwnerMaintenanceBinding };
export type OwnerMaintenanceFinishResult = RecorderFailure | Readonly<Bound & (
  { status: "draft"; additions: readonly MaintenanceAdditionFor<OwnerFullReadReference>[]; changes: readonly MaintenanceChangeFor<OwnerFullReadReference>[] } |
  { status: "no_submission" | "rejected" | "incomplete" | "cannot_fit" } |
  { status: "withheld"; reason: Exclude<RecorderTerminal,"clean"> })>;
export interface OwnerMaintenanceRecorder {
  registerFullReads(reads: readonly OwnerFullReadInput[]): Promise<PreflightResult>;
  preflight(ids: readonly string[]): Promise<PreflightResult>;
  submit(modelJson: string): Promise<MaintenanceSubmitResult>;
  finish(ending: RecorderTerminal): Promise<OwnerMaintenanceFinishResult>;
  abandon(): void;
}
export interface CapturedOwnerMaintenanceRecorder {
  readonly binding: OwnerMaintenanceBinding;
  readonly active: readonly OwnerFullReadReference[];
  references: readonly OwnerFullReadReference[];
}
export function ownerReadReference(p: PositionedOwnerRecord, state: OwnerFullReadReference["state"] = "active", membershipEventDigest: string | null = null): OwnerFullReadReference {
  const h=p.header;
  return Object.freeze({id:h.id,recordKind:h.kind,birthWindow:h.birthWindow,createdRevision:h.createdRevision,appendOrdinal:h.appendOrdinal,integrityDigest:h.integrityDigest,positionDigest:p.positionDigest,membershipEventDigest,state});
}
export function coreOwnerReadReference(r: OwnerFullReadReference) {
  return {id:r.id,kind:r.recordKind === "observation" ? "Observation" : "Reflection",birth_window:numeric(r.birthWindow),created_revision:numeric(r.createdRevision),append_ordinal:numeric(r.appendOrdinal),integrity_digest:r.integrityDigest,position_digest:r.positionDigest,membership_event_digest:r.membershipEventDigest,state:{state:r.state}};
}
export function coreOwnerMaintenanceBinding(b: OwnerMaintenanceBinding) { return {identity:coreOwnerMemoryIdentity(b.identity),kind:b.recordKind === "observation" ? "Observation" : "Reflection"}; }
export function registeredOwnerInventory(c: CapturedOwnerMaintenanceRecorder, added: readonly OwnerFullReadReference[]) {
  const next=[...c.references],seen=new Set<string>(),all=[...c.active,...c.references];
  for(const r of added) {
    if(r.recordKind!==c.binding.recordKind||seen.has(r.id))invalid();seen.add(r.id);
    const active=c.active.find(a=>a.id===r.id),prior=next.find(a=>a.id===r.id);
    if((active ? !same(active,r) : r.state === "active") || (prior && !same(prior,r)) || all.some(a=>a.createdRevision===r.createdRevision&&a.appendOrdinal===r.appendOrdinal&&a.id!==r.id))invalid();
    if(!prior) {next.push(r);all.push(r);}
  }
  if(next.length>128)invalid();
  fit(Buffer.byteLength(historicalCoreJson([coreOwnerMaintenanceBinding(c.binding),next.map(coreOwnerReadReference)])),RECORDING_BYTES);
  return Object.freeze(next);
}
export function captureOwnerFullReads(input: unknown, c: CapturedOwnerMaintenanceRecorder) {
  const i=c.binding.identity,raw=array(input,128),references:OwnerFullReadReference[]=[],reads:OwnerFullReadInput[]=[];
  let used=2;
  for(const v of raw) {
    const r=plainData(v,["membership","body"]),m=ownerMembership(r.membership,i.owner,i.window,i.cut,i.viewVersion),p=m.record;
    if(m.state === "not_yet_in_window" || p.header.kind!==c.binding.recordKind)invalid();
    const b=captureOwnerBody(r.body,p.header),derivation=b.record.derivation.kind;
    if((p.origin==="observer"&&derivation!=="observation")||(p.origin==="reflector"&&derivation!=="reflection")||(p.origin==="maintenance"&&derivation!==`consolidated_${p.header.kind}`)||b.record.metadata.proposedClassification.kind!=="not_configured"||b.record.metadata.admittedClassification.kind!=="not_configured")invalid();
    used+=Buffer.byteLength(historicalCoreJson([coreOwnerMemoryIdentity(i),coreOwnerMembership(m),{header:coreOwnerHeader(b.header),record:coreRecord(b.record)}]))+Number(reads.length>0);fit(used);
    const event=m.state==="active"?null:createHash("sha256").update("om-owner-maintenance-read-event-v1\0").update(historicalCoreJson(m.event===null?null:coreMembershipEvent(m.event,numeric))).digest("hex");
    references.push(ownerReadReference(p,m.state,event));reads.push(Object.freeze({membership:m,body:b}));
  }
  // Rust owns atomic registration/refusal. Validate a claimed success against
  // compact captured references afterward, then discard the exact read bodies.
  const json=text(JSON.stringify({wireVersion:3,profile:"installed_owner_maintenance_v1",identity:i,reads}),OWNER_MAINTENANCE_INPUT_BYTES,false);
  return {json,references,reads:Object.freeze(reads)};
}
export function validateOwnerMaintenanceReply(input: unknown, operation: "registerFullReads" | "preflight" | "submit" | "finish", c: CapturedOwnerMaintenanceRecorder, ending?: RecorderTerminal): PreflightResult | MaintenanceSubmitResult | OwnerMaintenanceFinishResult {
  const parsed=canonicalReply(input,RECORDING_BYTES);
  if(operation!=="finish") return validateMaintenanceReply(input,operation,undefined) as PreflightResult | MaintenanceSubmitResult;
  const r=plainData(parsed,["wireVersion","status","stage","binding","additions","changes","reason","code","index"],["stage","binding","additions","changes","reason","code","index"]);
  if(r.status==="error")return validateRecordingError(parsed,["TOO_LARGE","BUSY","CLOSED","NATIVE_FAILURE"]);
  if(r.wireVersion!==3||r.stage!=="installed_maintenance"||!same(r.binding,c.binding))invalid();
  const base:Bound={wireVersion:3,stage:"installed_maintenance",binding:c.binding};
  if(r.status==="withheld") {
    plainData(parsed,["wireVersion","status","stage","binding","reason"]);
    const reason=terminal(r.reason);if(reason==="clean"||reason!==ending)invalid();return Object.freeze({...base,status:"withheld",reason});
  }
  if(ending!=="clean")invalid();
  if(r.status!=="draft") {
    plainData(parsed,["wireVersion","status","stage","binding"]);
    if(!["no_submission","rejected","incomplete","cannot_fit"].includes(r.status as string))invalid();
    return Object.freeze({...base,status:r.status as "no_submission"|"rejected"|"incomplete"|"cannot_fit"});
  }
  plainData(parsed,["wireVersion","status","stage","binding","additions","changes"]);
  const draft=validateMaintenanceDraft<OwnerFullReadReference>({ additions:r.additions, changes:r.changes },value=>{
    const raw=plainData(value,["id","recordKind","birthWindow","createdRevision","appendOrdinal","integrityDigest","positionDigest","membershipEventDigest","state"]),key=id(raw.id),known=c.references.find(r=>r.id===key);
    if(!known||!same({...raw},known))invalid();return known;
  });
  const result=Object.freeze({...base,status:"draft" as const,...draft});
  text(JSON.stringify(result),RECORDING_BYTES,false);return result;
}
