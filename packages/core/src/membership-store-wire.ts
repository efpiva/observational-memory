import { createHash } from "node:crypto";
import { id, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { coreHeader, recordHeader } from "./exact-record-wire.ts";
import type { RecordHeader } from "./exact-record-wire.ts";
import { coreRecord, memoryRecord } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import { bounds, compareCreation, digest, revision } from "./stage-store-wire.ts";
import type { SourceBounds } from "./stage-store-wire.ts";
import { coreScope, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";

/** Protected structural assertions. None of these types grants policy or model authority. */
export type MaintenanceKind = "observation" | "reflection";
export interface PositionedRecord { readonly header:RecordHeader; readonly birthWindow:string; readonly bounds:SourceBounds; readonly origin:"observer"|"reflector"|"maintenance" }
export type MembershipAction = {readonly action:"remove";readonly reason:"duplicate"|"superseded"|"low_value";readonly rationale:string;readonly replacements:readonly string[]} | {readonly action:"restore";readonly rationale:string};
export interface MembershipChange {readonly recordId:string;readonly action:MembershipAction}
export interface MembershipEvent {readonly batchId:string;readonly revision:string;readonly ordinal:string;readonly action:MembershipAction}
export interface RecordMembership {readonly record:PositionedRecord;readonly state:"active"|"removed"|"archived_by_reset"|"not_yet_in_window";readonly event:MembershipEvent|null}
export interface ActiveMemorySnapshot {readonly scope:RuntimeScope;readonly processingStart:string;readonly cut:string;readonly viewVersion:string;readonly active:readonly PositionedRecord[]}
export interface MaintenanceIdentity {readonly pressure:string;readonly target:string;readonly renderer:string;readonly estimator:string;readonly policy:string;readonly operatorRetry:string|null}
export interface MaintenanceAttempt {readonly scope:RuntimeScope;readonly processingStart:string;readonly kind:MaintenanceKind;readonly id:string;readonly revision:string;readonly triggerDigest:string;readonly snapshotDigest:string;readonly viewVersion:string;readonly cut:string}
export type MaintenanceOutcome = "started"|"failed"|"no_progress"|"completed";
export interface MaintenanceProgress {readonly attempt:MaintenanceAttempt;readonly outcome:MaintenanceOutcome;readonly batchId:string|null}
export interface MaintenanceProposal {readonly attempt:MaintenanceAttempt;readonly snapshot:ActiveMemorySnapshot;readonly batchId:string;readonly fullyRead:readonly RecordMembership[];readonly additions:readonly MemoryRecord[];readonly changes:readonly MembershipChange[]}
export interface MaintenanceBatch {readonly batchId:string;readonly digest:string;readonly attempt:MaintenanceAttempt;readonly beforeVersion:string;readonly afterVersion:string;readonly committedRevision:string;readonly addedIds:readonly string[];readonly changes:readonly MembershipChange[];readonly outcome:"no_progress"|"completed"}
export interface ReadMembershipsRequest extends ScopedStoreRequest {processingStart:string;cut:string;headers:readonly RecordHeader[]}
export interface ActiveMemorySnapshotRequest extends ScopedStoreRequest {processingStart:string}
export interface BeginMaintenanceRequest extends ScopedStoreRequest {snapshot:ActiveMemorySnapshot;kind:MaintenanceKind;attemptId:string;identity:MaintenanceIdentity}
export interface MaintenanceProgressRequest extends ActiveMemorySnapshotRequest {kind:MaintenanceKind}
export interface MaintenanceAttemptRequest extends MaintenanceProgressRequest {attemptId:string}
export interface FailMaintenanceRequest extends ScopedStoreRequest {attempt:MaintenanceAttempt}
export interface PublishMaintenanceRequest extends ScopedStoreRequest {proposal:MaintenanceProposal}
export interface MaintenanceBatchRequest extends ActiveMemorySnapshotRequest {batchId:string;expectedDigest:string}
export const MEMBERSHIP_OPERATIONS=["read_memberships","read_active_memory_snapshot","begin_maintenance","read_maintenance_progress","read_maintenance_attempt","fail_maintenance","publish_maintenance","read_maintenance_batch"] as const;
export type MembershipOperation=typeof MEMBERSHIP_OPERATIONS[number];
export type MembershipReply=readonly RecordMembership[]|ActiveMemorySnapshot|MaintenanceAttempt|MaintenanceProgress|MaintenanceBatch|null;
type Data=Record<string,unknown>;
const MAX=8*1024*1024;
const same=(a:unknown,b:unknown)=>JSON.stringify(a)===JSON.stringify(b);
const le=(a:string,b:string)=>BigInt(a)<=BigInt(b);
function sameScope(a:RuntimeScope,b:RuntimeScope):void{for(const k of scopeKeys)if(a[k]!==b[k])invalid();}
function kind(v:unknown):MaintenanceKind{if(v!=="observation"&&v!=="reflection")invalid();return v;}
// Charged while walking, before retaining another potentially large header/record.
function budget(){let used=0;return(v:unknown)=>{used+=Buffer.byteLength(coreJson(v));if(used>MAX)invalid();};}
function ids(v:unknown,max:number):readonly string[]{const a=array(v,max).map(id);if(new Set(a).size!==a.length)invalid();return Object.freeze(a);}
export function positioned(v:unknown,s:RuntimeScope):PositionedRecord{
 const p=plainData(v,["header","birthWindow","bounds","origin"]),header=recordHeader(p.header,s),birthWindow=revision(p.birthWindow),b=bounds(p.bounds);
 if(p.origin!=="observer"&&p.origin!=="reflector"&&p.origin!=="maintenance")invalid();
 if(!le(birthWindow,header.createdRevision)||birthWindow===header.createdRevision||!le(b.end.item,header.createdRevision)||b.end.item===header.createdRevision)invalid();
 if(p.origin!=="maintenance"&&(!le(birthWindow,b.start.item)||birthWindow===b.start.item||header.kind!==(p.origin==="observer"?"observation":"reflection")))invalid();
 return Object.freeze({header,birthWindow,bounds:b,origin:p.origin});
}
export function action(v:unknown):MembershipAction{
 const a=plainData(v,["action","reason","rationale","replacements"],["reason","replacements"]),rationale=text(a.rationale,4096);if(!rationale.trim())invalid();
 if(a.action==="restore"){plainData(v,["action","rationale"]);return Object.freeze({action:a.action,rationale});}
 plainData(v,["action","reason","rationale","replacements"]);if(a.action!=="remove"||(a.reason!=="duplicate"&&a.reason!=="superseded"&&a.reason!=="low_value"))invalid();
 const replacements=ids(a.replacements,128);if(a.reason!=="low_value"&&!replacements.length)invalid();return Object.freeze({action:a.action,reason:a.reason,rationale,replacements});
}
export function change(v:unknown):MembershipChange{const c=plainData(v,["recordId","action"]);return Object.freeze({recordId:id(c.recordId),action:action(c.action)});}
export function membershipEvent(v:unknown):MembershipEvent{const e=plainData(v,["batchId","revision","ordinal","action"]);const event=Object.freeze({batchId:id(e.batchId),revision:revision(e.revision,true),ordinal:revision(e.ordinal),action:action(e.action)});if(!le(event.ordinal,"63"))invalid();return event;}
export function coreMembershipEvent(e:MembershipEvent,decimal:(v:string)=>unknown=v=>v){return{batch_id:e.batchId,revision:decimal(e.revision),ordinal:decimal(e.ordinal),action:e.action};}
function membership(v:unknown,s:RuntimeScope,w:string,cut:string):RecordMembership{
 const m=plainData(v,["record","state","event"]),record=positioned(m.record,s);let event:MembershipEvent|null=null;
 if(m.event!==null){event=membershipEvent(m.event);if(le(event.revision,record.header.createdRevision)||!le(event.revision,cut))invalid();}
 const future=!le(record.birthWindow,w)||!le(record.header.createdRevision,cut);
 const state=future?"not_yet_in_window":event===null?(record.birthWindow===w?"active":"archived_by_reset"):event.action.action==="restore"?"active":"removed";
 if(m.state!==state||(future&&event!==null))invalid();return Object.freeze({record,state,event});
}
export function snapshot(v:unknown,s:RuntimeScope):ActiveMemorySnapshot{
 const a=plainData(v,["scope","processingStart","cut","viewVersion","active"]),scope=Object.freeze(runtimeScope(a.scope));sameScope(scope,s);
 const processingStart=revision(a.processingStart),cut=revision(a.cut),viewVersion=revision(a.viewVersion);if(!le(processingStart,cut)||!le(viewVersion,cut))invalid();
 const charge=budget(),seen=new Set<string>();let previous:{revision:string;ordinal:string}|null=null;
 const active=array(a.active,4096).map(v=>{const r=positioned(v,s),c={revision:r.header.createdRevision,ordinal:r.header.appendOrdinal};charge(corePositioned(r));if(!le(r.birthWindow,processingStart)||!le(c.revision,cut)||seen.has(r.header.id)||(previous!==null&&compareCreation(previous,c)>=0))invalid();seen.add(r.header.id);previous=c;return r;});
 const result=Object.freeze({scope,processingStart,cut,viewVersion,active:Object.freeze(active)});if(Buffer.byteLength(coreJson(coreSnapshot(result)))>MAX)invalid();return result;
}
function attempt(v:unknown,s:RuntimeScope):MaintenanceAttempt{
 const a=plainData(v,["scope","processingStart","kind","id","revision","triggerDigest","snapshotDigest","viewVersion","cut"]),scope=Object.freeze(runtimeScope(a.scope));sameScope(scope,s);
 const result=Object.freeze({scope,processingStart:revision(a.processingStart),kind:kind(a.kind),id:id(a.id),revision:revision(a.revision,true),triggerDigest:digest(a.triggerDigest),snapshotDigest:digest(a.snapshotDigest),viewVersion:revision(a.viewVersion),cut:revision(a.cut)});
 if(!le(result.processingStart,result.cut)||!le(result.viewVersion,result.cut))invalid();return result;
}
function identity(v:unknown):MaintenanceIdentity{const i=plainData(v,["pressure","target","renderer","estimator","policy","operatorRetry"]),pressure=revision(i.pressure,true),target=revision(i.target,true);if(!le(target,pressure))invalid();return Object.freeze({pressure,target,renderer:id(i.renderer),estimator:id(i.estimator),policy:id(i.policy),operatorRetry:optionalId(i.operatorRetry)});}
export function proposal(v:unknown,s:RuntimeScope):MaintenanceProposal{
 const p=plainData(v,["attempt","snapshot","batchId","fullyRead","additions","changes"]),a=attempt(p.attempt,s),snap=snapshot(p.snapshot,s);bindSnapshot(a,snap);
 const charge=budget();charge(coreSnapshot(snap));charge(coreAttempt(a));const seen=new Set<string>();
 const fullyRead=array(p.fullyRead,128).map(v=>{const m=membership(v,s,a.processingStart,a.cut);charge(coreMembership(m));if(m.record.header.kind!==a.kind||m.state==="not_yet_in_window"||seen.has(m.record.header.id))invalid();seen.add(m.record.header.id);return m;});
 let textBytes=0,recordBytes=0;const added=new Set<string>();
 const additions=array(p.additions,64).map(v=>{const r=memoryRecord(v);charge(coreRecord(r));textBytes+=Buffer.byteLength(r.text);recordBytes+=Buffer.byteLength(coreJson(coreRecord(r)));if(textBytes>65536||recordBytes>512*1024||r.derivation.kind!==(a.kind==="observation"?"consolidated_observation":"consolidated_reflection")||seen.has(r.id)||added.has(r.id))invalid();const parents=r.derivation.kind==="consolidated_reflection"?r.derivation.reflectionIds:r.derivation.kind==="consolidated_observation"?r.derivation.observationIds:[];if(parents.length<2||parents.some(id=>!seen.has(id)))invalid();added.add(r.id);return r;});
 const changed=new Set<string>();const changes=array(p.changes,64).map(v=>{const c=change(v);charge(coreChange(c));if(!seen.has(c.recordId)||changed.has(c.recordId))invalid();changed.add(c.recordId);if(c.action.action==="remove"&&c.action.replacements.some(id=>!seen.has(id)&&!added.has(id)))invalid();return c;});
 const result=Object.freeze({attempt:a,snapshot:snap,batchId:id(p.batchId),fullyRead:Object.freeze(fullyRead),additions:Object.freeze(additions),changes:Object.freeze(changes)});if(Buffer.byteLength(coreJson(coreProposal(result)))>MAX)invalid();return result;
}
export function corePositioned(r:PositionedRecord){return{header:coreHeader(r.header),birth_window:r.birthWindow,bounds:r.bounds,origin:r.origin};}
export function coreSnapshot(s:ActiveMemorySnapshot){return{scope:coreScope(s.scope),processing_start:s.processingStart,cut:s.cut,view_version:s.viewVersion,active:s.active.map(corePositioned)};}
function coreAttempt(a:MaintenanceAttempt){return{scope:coreScope(a.scope),processing_start:a.processingStart,kind:a.kind==="observation"?"Observation":"Reflection",id:a.id,revision:a.revision,trigger_digest:a.triggerDigest,snapshot_digest:a.snapshotDigest,view_version:a.viewVersion,cut:a.cut};}
function coreMembership(m:RecordMembership){return{record:corePositioned(m.record),state:{state:m.state},event:m.event===null?null:coreMembershipEvent(m.event)};}
export function coreChange(c:MembershipChange){return{record_id:c.recordId,action:c.action};}
export function coreProposal(p:MaintenanceProposal){return{attempt:coreAttempt(p.attempt),snapshot:coreSnapshot(p.snapshot),batch_id:p.batchId,fully_read:p.fullyRead.map(coreMembership),additions:p.additions.map(coreRecord),changes:p.changes.map(coreChange)};}
const decimalKeys=new Set(["birth_window","processing_start","cut","view_version","created_revision","append_ordinal","revision","ordinal","segment","item","message","fragment","sequence","UnixMillis","before_version","after_version","committed_revision"]);
export function coreJson(v:unknown):string{return JSON.stringify(v,(key,value)=>decimalKeys.has(key)&&typeof value==="string"?(JSON as typeof JSON & {rawJSON(v:string):unknown}).rawJSON(value):value);}
function hash(domain:string,v:unknown):string{const h=createHash("sha256");for(const f of [domain,coreJson(v)]){const b=Buffer.from(f),size=Buffer.alloc(8);size.writeBigUInt64BE(BigInt(b.length));h.update(size).update(b);}return h.digest("hex");}
export function snapshotDigest(s:ActiveMemorySnapshot):string{return hash("om-maintenance-snapshot-v1",coreSnapshot(s));}
function bindSnapshot(a:MaintenanceAttempt,s:ActiveMemorySnapshot):void{if(a.processingStart!==s.processingStart||a.cut!==s.cut||a.viewVersion!==s.viewVersion||a.snapshotDigest!==snapshotDigest(s))invalid();}
/** Pure request commitment, not authority or an execution receipt. */
export function maintenanceProposalDigest(input:MaintenanceProposal):string{const s=runtimeScope(plainData(plainData(input,["attempt","snapshot","batchId","fullyRead","additions","changes"]).attempt,["scope","processingStart","kind","id","revision","triggerDigest","snapshotDigest","viewVersion","cut"]).scope);return hash("om-maintenance-proposal-v1",coreProposal(proposal(input,s)));}
export function membershipRequestFields(op:MembershipOperation):readonly string[]{switch(op){case"read_memberships":return["processingStart","cut","headers"];case"read_active_memory_snapshot":return["processingStart"];case"begin_maintenance":return["snapshot","kind","attemptId","identity"];case"read_maintenance_progress":return["processingStart","kind"];case"read_maintenance_attempt":return["processingStart","kind","attemptId"];case"fail_maintenance":return["attempt"];case"publish_maintenance":return["proposal"];case"read_maintenance_batch":return["processingStart","batchId","expectedDigest"];}}
export function captureMembershipCommand(op:MembershipOperation,r:Data,s:RuntimeScope):Data{
 switch(op){case"read_memberships":{const processingStart=revision(r.processingStart),cut=revision(r.cut);if(!le(processingStart,cut))invalid();const charge=budget(),headers=array(r.headers,128).map(v=>{const h=recordHeader(v,s);charge(coreHeader(h));return h;});if(Buffer.byteLength(coreJson(headers.map(coreHeader)))>MAX)invalid();return{processingStart,cut,headers:Object.freeze(headers)};}
 case"read_active_memory_snapshot":return{processingStart:revision(r.processingStart)};
 case"begin_maintenance":return{snapshot:snapshot(r.snapshot,s),kind:kind(r.kind),attemptId:id(r.attemptId),identity:identity(r.identity)};
 case"read_maintenance_progress":case"read_maintenance_attempt":return{processingStart:revision(r.processingStart),kind:kind(r.kind),...(op==="read_maintenance_attempt"?{attemptId:id(r.attemptId)}:{})};
 case"fail_maintenance":return{attempt:attempt(r.attempt,s)};
 case"publish_maintenance":return{proposal:proposal(r.proposal,s)};
 case"read_maintenance_batch":return{processingStart:revision(r.processingStart),batchId:id(r.batchId),expectedDigest:digest(r.expectedDigest)};}
}
function progress(v:unknown,s:RuntimeScope):MaintenanceProgress{const p=plainData(v,["attempt","outcome","batchId"]),a=attempt(p.attempt,s),batchId=optionalId(p.batchId);if(p.outcome!=="started"&&p.outcome!=="failed"&&p.outcome!=="no_progress"&&p.outcome!=="completed")invalid();if((p.outcome==="completed"||p.outcome==="no_progress")!==(batchId!==null))invalid();return Object.freeze({attempt:a,outcome:p.outcome,batchId});}
function batch(v:unknown,s:RuntimeScope):MaintenanceBatch{
 const b=plainData(v,["batchId","digest","attempt","beforeVersion","afterVersion","committedRevision","addedIds","changes","outcome"]),a=attempt(b.attempt,s),addedIds=ids(b.addedIds,64),charge=budget(),seen=new Set<string>(),changes=array(b.changes,64).map(v=>{const c=change(v);charge(coreChange(c));if(seen.has(c.recordId)||addedIds.includes(c.recordId))invalid();seen.add(c.recordId);return c;});
 const beforeVersion=revision(b.beforeVersion),afterVersion=revision(b.afterVersion),committedRevision=revision(b.committedRevision,true),empty=!addedIds.length&&!changes.length;
 if(beforeVersion!==a.viewVersion||le(committedRevision,a.cut)||(empty?(b.outcome!=="no_progress"||afterVersion!==beforeVersion):(b.outcome!=="completed"||afterVersion!==committedRevision)))invalid();
 const result=Object.freeze({batchId:id(b.batchId),digest:digest(b.digest),attempt:a,beforeVersion,afterVersion,committedRevision,addedIds,changes:Object.freeze(changes),outcome:b.outcome as "no_progress"|"completed"});
 const core={batch_id:result.batchId,digest:result.digest,attempt:coreAttempt(a),before_version:beforeVersion,after_version:afterVersion,committed_revision:committedRevision,added_ids:addedIds,changes:changes.map(coreChange),outcome:result.outcome};
 if(Buffer.byteLength(coreJson(core))>MAX)invalid();return result;
}
export function validateMembershipReply(op:MembershipOperation,v:unknown,c:Data,s:RuntimeScope):MembershipReply{
 if(Buffer.byteLength(JSON.stringify(v))>12*1024*1024)invalid();
 if(op==="read_memberships"){const headers=c.headers as readonly RecordHeader[],charge=budget(),values=array(v,128);if(values.length!==headers.length)invalid();const result=Object.freeze(values.map((v,i)=>{const m=membership(v,s,c.processingStart as string,c.cut as string);charge(coreMembership(m));if(!same(m.record.header,headers[i]))invalid();return m;}));if(Buffer.byteLength(coreJson(result.map(coreMembership)))>MAX)invalid();return result;}
 if(op==="read_active_memory_snapshot"){const a=snapshot(v,s);if(a.processingStart!==c.processingStart)invalid();return a;}
 if(op==="begin_maintenance"){const a=attempt(v,s);if(a.kind!==c.kind||a.id!==c.attemptId)invalid();bindSnapshot(a,c.snapshot as ActiveMemorySnapshot);return a;}
 if(op==="read_maintenance_progress"||op==="read_maintenance_attempt"){if(v===null)return null;const p=progress(v,s);if(p.attempt.processingStart!==c.processingStart||p.attempt.kind!==c.kind||(op==="read_maintenance_attempt"&&p.attempt.id!==c.attemptId))invalid();return p;}
 if(op==="fail_maintenance"){const p=progress(v,s);if(!same(p.attempt,c.attempt)||p.outcome!=="failed"||p.batchId!==null)invalid();return p;}
 if(v===null){if(op!=="read_maintenance_batch")invalid();return null;}
 const b=batch(v,s);
 if(op==="read_maintenance_batch"){if(b.attempt.processingStart!==c.processingStart||b.batchId!==c.batchId||b.digest!==c.expectedDigest)invalid();}
 else{const p=c.proposal as MaintenanceProposal;if(!same(b.attempt,p.attempt)||b.batchId!==p.batchId||b.digest!==hash("om-maintenance-proposal-v1",coreProposal(p))||!same(b.addedIds,p.additions.map(r=>r.id))||!same(b.changes,p.changes))invalid();}
 return b;
}
