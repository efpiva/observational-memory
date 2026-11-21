import { createHash } from "node:crypto";
import { counter, id, optionalId, plainData, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { captureBoundRecord, coreHeader } from "./exact-record-wire.ts";
import type { BoundRecord } from "./exact-record-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { coreJson, coreSnapshot } from "./membership-store-wire.ts";
import type { PositionedRecord } from "./membership-store-wire.ts";
import { bounded, digest, revision } from "./stage-store-wire.ts";
import type { StageCursor, StageProgress } from "./stage-store-wire.ts";
import { coreScope, projectionState, scope as runtimeScope } from "./runtime-store-wire.ts";
import type { ProjectionState, RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";

/** Protected metadata and caller assertions, never exposure or coverage authority. */
export interface ProjectionHead { readonly selectionId:string; readonly digest:string; readonly revision:string }
export interface ProjectionSourceEntry { readonly entryId:string; readonly effectiveParentId:string|null; readonly visibleOrdinal:string; readonly completeMessageSha256:string }
export interface ProjectionCapturedTurn { readonly advancementId:string; readonly recordedRevision:string; readonly deliveredMessagesDigest:AdmissionDescriptor["deliveredMessagesDigest"]; readonly entries:readonly ProjectionSourceEntry[] }
export interface ProjectionSourceBinding { readonly readerProfile:string; readonly readerStart:"transcript"|"reset_window"; readonly selectedTerminalCursor:string; readonly selectedTerminalEntryId:string; readonly selectedPrefixMessageCount:number; readonly expectedOwner:AdmissionDescriptor["owner"]; readonly turns:readonly ProjectionCapturedTurn[]; readonly selectedTurnCount:number }
export interface SaveProjection { readonly selectionId:string; readonly expectedPredecessor:ProjectionHead|null; readonly state:ProjectionState; readonly bodies:readonly BoundRecord[]; readonly source:ProjectionSourceBinding; readonly policyBinding:string }
export interface ProjectionRendering { readonly selectedIds:readonly string[]; readonly rendererVersion:"om-memory-jsonl-v1"; readonly estimatorVersion:"utf8-ceil-div4-v1"; readonly orderingVersion:"source-end-creation-v1"; readonly textSha256:string; readonly emittedBytes:number; readonly estimatedTokens:number }
export interface ProjectionManifest { readonly selectionId:string; readonly selectionRevision:string; readonly predecessor:ProjectionHead|null; readonly requestDigest:string; readonly state:ProjectionState; readonly source:ProjectionSourceBinding; readonly policyBinding:string; readonly rendering:ProjectionRendering }
export interface SavedProjection { readonly head:ProjectionHead; readonly manifest:ProjectionManifest }
export interface SelectedProjection { readonly processingStart:string; readonly selected:SavedProjection|null }
export interface ProjectionSaveReceipt { readonly head:ProjectionHead; readonly duplicate:boolean; readonly stillSelected:boolean }
export interface SaveProjectionRequest extends ScopedStoreRequest { request:SaveProjection }
export interface ReadSavedProjectionRequest extends ScopedStoreRequest { selectionId:string; expectedRequestDigest:string }
export const PROJECTION_OPERATIONS=["save_projection","read_selected_projection","read_saved_projection"] as const;
export type ProjectionOperation=typeof PROJECTION_OPERATIONS[number];
export type ProjectionReply=ProjectionSaveReceipt|SelectedProjection|SavedProjection|null;
type Data=Record<string,unknown>;
const MAX=8*1024*1024;
const same=(a:unknown,b:unknown)=>JSON.stringify(a)===JSON.stringify(b);
// New numeric fields are explicitly raw, not dependent on a key-name replacer.
const raw=(v:string)=>(JSON as typeof JSON & {rawJSON(v:string):unknown}).rawJSON(v);
function size(v:unknown,max=MAX):number {const n=Buffer.byteLength(coreJson(v));if(n>max)invalid();return n;}
function wireSize(v:unknown):void {if(Buffer.byteLength(JSON.stringify(v))>MAX)invalid();}
function head(v:unknown):ProjectionHead {const h=plainData(v,["selectionId","digest","revision"]);return Object.freeze({selectionId:id(h.selectionId),digest:digest(h.digest),revision:revision(h.revision,true)});}
/** Pure source-shape capture. Optional state retains persistence's exact cut checks. */
export function source(v:unknown,state?:ProjectionState):ProjectionSourceBinding {
 const s=plainData(v,["readerProfile","readerStart","selectedTerminalCursor","selectedTerminalEntryId","selectedPrefixMessageCount","expectedOwner","turns","selectedTurnCount"]);
 if(s.readerStart!=="transcript"&&s.readerStart!=="reset_window")invalid();
 const o=plainData(s.expectedOwner,["engineId","pluginId"]),expectedOwner=Object.freeze({engineId:id(o.engineId),pluginId:optionalId(o.pluginId)});
 const selectedTerminalCursor=text(s.selectedTerminalCursor,16384,false);if(!selectedTerminalCursor.length)invalid();
 const ids=new Set<string>(),entries=new Set<string>();let count=0,previousRevision=BigInt(state?.checkpoint.start??"0"),previousOrdinal=0n;
 const turns=array(s.turns,64).map(v=>{
  const t=plainData(v,["advancementId","recordedRevision","deliveredMessagesDigest","entries"]),advancementId=id(t.advancementId),recordedRevision=revision(t.recordedRevision,true);
  if(ids.has(advancementId)||BigInt(recordedRevision)<=previousRevision||BigInt(recordedRevision)>BigInt(state?.checkpoint.current??"9223372036854775807"))invalid();ids.add(advancementId);previousRevision=BigInt(recordedRevision);
  const d=plainData(t.deliveredMessagesDigest,["scheme","value"]);if(d.scheme!=="delivered-messages-json-v1-sha256")invalid();
  const deliveredMessagesDigest=Object.freeze({scheme:d.scheme,value:digest(d.value)});
  const values=array(t.entries,128).map(v=>{if(++count>128)invalid();const e=plainData(v,["entryId","effectiveParentId","visibleOrdinal","completeMessageSha256"]),entryId=id(e.entryId),visibleOrdinal=counter(e.visibleOrdinal,"9007199254740991",true);if(entries.has(entryId)||BigInt(visibleOrdinal)<=previousOrdinal)invalid();entries.add(entryId);previousOrdinal=BigInt(visibleOrdinal);return Object.freeze({entryId,effectiveParentId:optionalId(e.effectiveParentId),visibleOrdinal,completeMessageSha256:digest(e.completeMessageSha256)});});
  if(!values.length)invalid();return Object.freeze({advancementId,recordedRevision,deliveredMessagesDigest,entries:Object.freeze(values)});
 });
 if(!turns.length||(state&&turns.at(-1)!.recordedRevision!==state.checkpoint.current))invalid();
 const selectedTurnCount=bounded(s.selectedTurnCount,turns.length),selectedPrefixMessageCount=bounded(s.selectedPrefixMessageCount,128),selectedTerminalEntryId=id(s.selectedTerminalEntryId),prefix=turns.slice(0,selectedTurnCount);
 if(prefix.reduce((n,t)=>n+t.entries.length,0)!==selectedPrefixMessageCount||prefix.at(-1)!.entries.at(-1)!.entryId!==selectedTerminalEntryId)invalid();
 const result=Object.freeze({readerProfile:id(s.readerProfile),readerStart:s.readerStart,selectedTerminalCursor,selectedTerminalEntryId,selectedPrefixMessageCount,expectedOwner,turns:Object.freeze(turns),selectedTurnCount});size(coreSource(result),1024*1024);return result;
}
function state(v:unknown,s:RuntimeScope):ProjectionState {const p=projectionState(v,s);if(p.scope.nativeGeneration===null||p.checkpoint.start===p.checkpoint.current)invalid();return p;}
export function saveProjection(v:unknown,s:RuntimeScope):SaveProjection {
 const r=plainData(v,["selectionId","expectedPredecessor","state","bodies","source","policyBinding"]),p=state(r.state,s),headers=new Map(p.snapshot.active.map(r=>[r.header.id,r])),seen=new Set<string>();
 let bytes=size(coreState(p));
 const bodies=array(r.bodies,4096).map(v=>{const b=plainData(v,["header","record"]),h=plainData(b.header,["scope","id","kind","createdRevision","appendOrdinal","admittedClassification","payloadDigest"]),position=headers.get(id(h.id));if(!position||seen.has(position.header.id))invalid();seen.add(position.header.id);const body=captureBoundRecord(v,s,position.header,p.snapshot.cut);const d=body.record.derivation.kind;if((position.origin==="observer"&&d!=="observation")||(position.origin==="reflector"&&d!=="reflection")||(position.origin==="maintenance"&&d!=="consolidated_observation"&&d!=="consolidated_reflection"))invalid();bytes+=size({header:coreHeader(body.header),record:coreRecord(body.record)});if(bytes>MAX)invalid();return body;});
 if(bodies.length!==headers.size)invalid();
 const result=Object.freeze({selectionId:id(r.selectionId),expectedPredecessor:r.expectedPredecessor===null?null:head(r.expectedPredecessor),state:p,bodies:Object.freeze(bodies),source:source(r.source,p),policyBinding:id(r.policyBinding)});size(coreRequest(result));wireSize(result);return result;
}
function coreCursor(c:StageCursor):unknown {return c.stage==="observer"?{stage:c.stage,captured_revision:raw(c.capturedRevision)}:{stage:c.stage,after:c.after===null?null:{revision:raw(c.after.revision),ordinal:raw(c.after.ordinal)}};}
function coreProgress(p:StageProgress):unknown {const r=p.lastResult;return{stage:p.stage,processing_start:raw(p.processingStart),revision:raw(p.revision),cursor:coreCursor(p.cursor),last_batch_id:p.lastBatchId,last_batch_digest:p.lastBatchDigest,last_result:r===null?null:{stage_revision:raw(r.stageRevision),scope_revision:raw(r.scopeRevision),cursor:coreCursor(r.cursor),record_ids:r.recordIds}};}
function coreState(s:ProjectionState):unknown {return{scope:coreScope(s.scope),checkpoint:{start:raw(s.checkpoint.start),current:raw(s.checkpoint.current)},observer:coreProgress(s.observer),reflector:coreProgress(s.reflector),snapshot:coreSnapshot(s.snapshot)};}
function coreHead(h:ProjectionHead):unknown {return{selection_id:h.selectionId,digest:h.digest,revision:raw(h.revision)};}
export function coreSource(s:ProjectionSourceBinding):unknown {return{reader_profile:s.readerProfile,reader_start:s.readerStart,selected_terminal_cursor:s.selectedTerminalCursor,selected_terminal_entry_id:s.selectedTerminalEntryId,selected_prefix_message_count:s.selectedPrefixMessageCount,expected_owner:{engine_id:s.expectedOwner.engineId,plugin_id:s.expectedOwner.pluginId},turns:s.turns.map(t=>({advancement_id:t.advancementId,recorded_revision:raw(t.recordedRevision),delivered_messages_digest:t.deliveredMessagesDigest,entries:t.entries.map(e=>({entry_id:e.entryId,effective_parent_id:e.effectiveParentId,visible_ordinal:raw(e.visibleOrdinal),complete_message_sha256:e.completeMessageSha256}))})),selected_turn_count:s.selectedTurnCount};}
function coreRequest(r:SaveProjection):unknown {return{selection_id:r.selectionId,expected_predecessor:r.expectedPredecessor===null?null:coreHead(r.expectedPredecessor),state:coreState(r.state),bodies:r.bodies.map(b=>({header:coreHeader(b.header),record:coreRecord(b.record)})),source:coreSource(r.source),policy_binding:r.policyBinding};}
function hash(domain:string,v:unknown):string {const h=createHash("sha256");for(const f of [domain,coreJson(v)]){const b=Buffer.from(f),size=Buffer.alloc(8);size.writeBigUInt64BE(BigInt(b.length));h.update(size).update(b);}return h.digest("hex");}
/** Complete ordered request commitment. Computing it is not permission to replay. */
export function projectionRequestDigest(v:SaveProjection):string {const p=plainData(v,["selectionId","expectedPredecessor","state","bodies","source","policyBinding"]),s=plainData(p.state,["scope","checkpoint","observer","reflector","snapshot"]);return hash("om-projection-request-v1",coreRequest(saveProjection(v,runtimeScope(s.scope))));}
function orderedIds(records:readonly PositionedRecord[]):string[] {return [...records].sort((a,b)=>{if(a.header.kind!==b.header.kind)return a.header.kind==="observation"?-1:1;for(const [x,y] of [[a.bounds.end.segment,b.bounds.end.segment],[a.bounds.end.item,b.bounds.end.item],[a.bounds.end.message,b.bounds.end.message],[a.bounds.end.fragment,b.bounds.end.fragment],[a.header.createdRevision,b.header.createdRevision],[a.header.appendOrdinal,b.header.appendOrdinal]]){if(BigInt(x)!==BigInt(y))return BigInt(x)<BigInt(y)?-1:1;}return 0;}).map(r=>r.header.id);}
function rendering(v:unknown,p:ProjectionState):ProjectionRendering {const r=plainData(v,["selectedIds","rendererVersion","estimatorVersion","orderingVersion","textSha256","emittedBytes","estimatedTokens"]),selectedIds=Object.freeze(array(r.selectedIds,4096).map(id)),emittedBytes=bounded(r.emittedBytes,MAX),estimatedTokens=bounded(r.estimatedTokens,MAX/4);if(r.rendererVersion!=="om-memory-jsonl-v1"||r.estimatorVersion!=="utf8-ceil-div4-v1"||r.orderingVersion!=="source-end-creation-v1"||estimatedTokens!==Math.ceil(emittedBytes/4)||!same(selectedIds,orderedIds(p.snapshot.active)))invalid();return Object.freeze({selectedIds,rendererVersion:r.rendererVersion,estimatorVersion:r.estimatorVersion,orderingVersion:r.orderingVersion,textSha256:digest(r.textSha256),emittedBytes,estimatedTokens});}
export function coreManifest(m:ProjectionManifest):unknown {const r=m.rendering;return{selection_id:m.selectionId,selection_revision:raw(m.selectionRevision),predecessor:m.predecessor===null?null:coreHead(m.predecessor),request_digest:m.requestDigest,state:coreState(m.state),source:coreSource(m.source),policy_binding:m.policyBinding,rendering:{selected_ids:r.selectedIds,renderer_version:r.rendererVersion,estimator_version:r.estimatorVersion,ordering_version:r.orderingVersion,text_sha256:r.textSha256,emitted_bytes:r.emittedBytes,estimated_tokens:r.estimatedTokens}};}
function saved(v:unknown,s:RuntimeScope):SavedProjection {const r=plainData(v,["head","manifest"]),h=head(r.head),m=plainData(r.manifest,["selectionId","selectionRevision","predecessor","requestDigest","state","source","policyBinding","rendering"]),p=state(m.state,s),predecessor=m.predecessor===null?null:head(m.predecessor),selectionId=id(m.selectionId),selectionRevision=revision(m.selectionRevision,true);if(selectionId!==h.selectionId||selectionRevision!==h.revision||(predecessor===null?selectionRevision!=="1":BigInt(predecessor.revision)+1n!==BigInt(selectionRevision)||predecessor.selectionId===selectionId))invalid();const manifest=Object.freeze({selectionId,selectionRevision,predecessor,requestDigest:digest(m.requestDigest),state:p,source:source(m.source,p),policyBinding:id(m.policyBinding),rendering:rendering(m.rendering,p)});size(coreManifest(manifest));if(hash("om-projection-manifest-v1",coreManifest(manifest))!==h.digest)invalid();const result=Object.freeze({head:h,manifest});size({head:coreHead(h),manifest:coreManifest(manifest)});wireSize(result);return result;}
function coreSaved(s:SavedProjection):unknown {return{head:coreHead(s.head),manifest:coreManifest(s.manifest)};}
export function projectionRequestFields(op:ProjectionOperation):readonly string[]{return op==="save_projection"?["request"]:op==="read_saved_projection"?["selectionId","expectedRequestDigest"]:[];}
export function captureProjectionCommand(op:ProjectionOperation,r:Data,s:RuntimeScope):Data {return op==="save_projection"?{request:saveProjection(r.request,s)}:op==="read_saved_projection"?{selectionId:id(r.selectionId),expectedRequestDigest:digest(r.expectedRequestDigest)}:{};}
export function validateProjectionReply(op:ProjectionOperation,v:unknown,c:Data,s:RuntimeScope):ProjectionReply {
 if(op==="save_projection"){const r=plainData(v,["head","duplicate","stillSelected"]),h=head(r.head),request=c.request as SaveProjection;if(typeof r.duplicate!=="boolean"||typeof r.stillSelected!=="boolean"||(!r.duplicate&&!r.stillSelected)||h.selectionId!==request.selectionId||BigInt(h.revision)!==(request.expectedPredecessor===null?1n:BigInt(request.expectedPredecessor.revision)+1n))invalid();return Object.freeze({head:h,duplicate:r.duplicate,stillSelected:r.stillSelected});}
 if(op==="read_saved_projection"){if(v===null)return null;const p=saved(v,s);if(p.head.selectionId!==c.selectionId||p.manifest.requestDigest!==c.expectedRequestDigest)invalid();return p;}
 const r=plainData(v,["processingStart","selected"]),processingStart=revision(r.processingStart),selected=r.selected===null?null:saved(r.selected,s);if(selected!==null&&selected.manifest.state.checkpoint.start!==processingStart)invalid();const result=Object.freeze({processingStart,selected});size({processing_start:raw(processingStart),selected:selected===null?null:coreSaved(selected)});wireSize(result);return result;
}
