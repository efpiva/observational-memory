import { createHash } from "node:crypto";
import { admissionDescriptor, counter, id, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import { array, invalid, source } from "./recording-wire.ts";
import type { RecorderSource, RecorderStage } from "./recording-wire.ts";
import { memoryRecord, memoryRecords, coreRecord, recordDecimals, coreSource, sourceDecimals } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import { scope as runtimeScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";
export type { MemoryRecord } from "./memory-record-wire.ts";
export interface SourcePosition { readonly segment:string; readonly item:string; readonly message:string; readonly fragment:string }
export interface SourceBounds { readonly start:SourcePosition; readonly end:SourcePosition }
export interface AcceptedSourceBinding { readonly source:RecorderSource; readonly origin:{readonly kind:"accepted_delivery";readonly advancementId:string;readonly capturedRevision:string;readonly messageIndex:string;readonly messageDigest:string} }
export interface CreationCoordinate {readonly revision:string;readonly ordinal:string}
export type StageCursor = {readonly stage:"observer";readonly capturedRevision:string} | {readonly stage:"reflector";readonly after:CreationCoordinate|null};
export interface StageCommitResult {readonly stageRevision:string;readonly scopeRevision:string;readonly cursor:StageCursor;readonly recordIds:readonly string[]}
export interface StageProgress {readonly stage:RecorderStage;readonly processingStart:string;readonly revision:string;readonly cursor:StageCursor;readonly lastBatchId:string|null;readonly lastBatchDigest:string|null;readonly lastResult:StageCommitResult|null}
export interface ObserverInput {readonly scope:RuntimeScope;readonly processingStart:string;readonly expectedStageRevision:string;readonly afterRevision:string;readonly capturedRevision:string;readonly target:AdmissionDescriptor;readonly messages:readonly {readonly rawJson:string;readonly binding:AcceptedSourceBinding;readonly position:SourcePosition}[];readonly maxBytes:number}
export interface ReflectorInput {readonly scope:RuntimeScope;readonly processingStart:string;readonly expectedStageRevision:string;readonly after:CreationCoordinate|null;readonly upperRevision:string;readonly limit:number;readonly maxBytes:number;readonly observations:readonly {readonly coordinate:CreationCoordinate;readonly record:MemoryRecord;readonly contentDigest:string;readonly bounds:SourceBounds}[]}
export interface WindowMemoryRequest extends ScopedStoreRequest {processingStart:string;maxRecords:number;maxTextBytes:number;maxBytes:number}
export interface WindowMemory {readonly processingStart:string;readonly revision:string;readonly records:readonly {readonly coordinate:CreationCoordinate;readonly record:MemoryRecord;readonly contentDigest:string;readonly bounds:SourceBounds}[]}
export interface StageProgressRequest extends ScopedStoreRequest {processingStart:string;stage:RecorderStage}
export interface PrepareObserverRequest extends ScopedStoreRequest {processingStart:string;maxBytes:number}
export interface PrepareReflectorRequest extends PrepareObserverRequest {limit:number}
export interface CommitObserverRequest extends ScopedStoreRequest {batchId:string;input:ObserverInput;records:readonly MemoryRecord[]}
export interface CommitReflectorRequest extends ScopedStoreRequest {batchId:string;input:ReflectorInput;records:readonly MemoryRecord[]}
export interface SourceBindingRequest extends ScopedStoreRequest {sourceId:string}
export interface RecordPositionRequest extends ScopedStoreRequest {recordId:string}
export interface RecordPosition {readonly processingStart:string;readonly bounds:SourceBounds}
export const STAGE_OPERATIONS = ["read_window_memory","read_stage_progress","prepare_observer","prepare_reflector","commit_observer","commit_reflector","read_source_binding","read_record_position"] as const;
export type StageOperation = typeof STAGE_OPERATIONS[number];
type Data=Record<string,unknown>;
const U64="18446744073709551615", I64="9223372036854775807";
function uint(v:unknown):string{return counter(v,U64);}
export function revision(v:unknown,positive=false):string{return counter(v,I64,positive);}
export function bounded(v:unknown,max:number):number{if(typeof v!=="number"||!Number.isSafeInteger(v)||v<1||v>max)invalid();return v;}
export function digest(v:unknown):string{if(typeof v!=="string"||!/^[a-f0-9]{64}$/.test(v))invalid();return v;}
function equal(a:unknown,b:unknown):boolean{return JSON.stringify(a)===JSON.stringify(b);}
function sameScope(a:RuntimeScope,b:RuntimeScope):void{for(const key of scopeKeys)if(a[key]!==b[key])invalid();}
function position(v:unknown):SourcePosition{const p=plainData(v,["segment","item","message","fragment"]);const r={segment:uint(p.segment),item:uint(p.item),message:uint(p.message),fragment:uint(p.fragment)};if(r.segment!=="1"||r.fragment!=="0"||r.item==="0"||BigInt(r.item)>BigInt(I64)||BigInt(r.message)>=4096n)invalid();return Object.freeze(r);}
function compare(a:SourcePosition,b:SourcePosition):number{for(const k of ["segment","item","message","fragment"] as const){if(BigInt(a[k])<BigInt(b[k]))return -1;if(BigInt(a[k])>BigInt(b[k]))return 1;}return 0;}
export function bounds(v:unknown):SourceBounds{const b=plainData(v,["start","end"]),start=position(b.start),end=position(b.end);if(compare(start,end)>0)invalid();return Object.freeze({start,end});}
function coordinate(v:unknown):CreationCoordinate{const c=plainData(v,["revision","ordinal"]);const r={revision:revision(c.revision,true),ordinal:uint(c.ordinal)};if(BigInt(r.ordinal)>=64n)invalid();return Object.freeze(r);}
export function compareCreation(a:CreationCoordinate,b:CreationCoordinate):number{return BigInt(a.revision)===BigInt(b.revision)?(BigInt(a.ordinal)<BigInt(b.ordinal)?-1:BigInt(a.ordinal)>BigInt(b.ordinal)?1:0):BigInt(a.revision)<BigInt(b.revision)?-1:1;}
export function cursor(v:unknown,expected:RecorderStage):StageCursor{const c=plainData(v,["stage",expected==="observer"?"capturedRevision":"after"]);if(c.stage!==expected)invalid();return expected==="observer"?Object.freeze({stage:expected,capturedRevision:revision(c.capturedRevision)}):Object.freeze({stage:expected,after:c.after===null?null:coordinate(c.after)});}
function result(v:unknown,stage:RecorderStage):StageCommitResult{const r=plainData(v,["stageRevision","scopeRevision","cursor","recordIds"]);const recordIds=array(r.recordIds,64).map(id);if(new Set(recordIds).size!==recordIds.length)invalid();const value={stageRevision:revision(r.stageRevision,true),scopeRevision:revision(r.scopeRevision,true),cursor:cursor(r.cursor,stage),recordIds:Object.freeze(recordIds)}; const floor=value.cursor.stage==="observer"?value.cursor.capturedRevision:value.cursor.after?.revision; if(floor===undefined||BigInt(value.scopeRevision)<=BigInt(floor)||BigInt(value.stageRevision)>BigInt(value.scopeRevision))invalid(); return Object.freeze(value);}
export function binding(v:unknown):AcceptedSourceBinding{const b=plainData(v,["source","origin"]),o=plainData(b.origin,["kind","advancementId","capturedRevision","messageIndex","messageDigest"]);if(o.kind!=="accepted_delivery")invalid();const s=source(b.source);const origin={kind:"accepted_delivery" as const,advancementId:id(o.advancementId),capturedRevision:revision(o.capturedRevision,true),messageIndex:uint(o.messageIndex),messageDigest:digest(o.messageDigest)};if(BigInt(origin.messageIndex)>=4096n||s.parentEntryId!==null||s.sequence!==null||s.contentDigest!==origin.messageDigest||!/^accepted:[a-f0-9]{64}$/.test(s.entryId))invalid();return Object.freeze({source:s,origin:Object.freeze(origin)});}
function coreScope(s:RuntimeScope){return {host_namespace:s.hostNamespace,persistence_domain:s.persistenceDomain,agent_id:s.agentId,native_store_id:s.nativeStoreId,session_key:s.sessionKey,session_id:s.sessionId,lineage_id:s.lineageId,native_generation:s.nativeGeneration,plugin_scope_epoch:s.pluginScopeEpoch};}
export function coreTarget(t:AdmissionDescriptor){const anchor=(a:AdmissionDescriptor["terminal"])=>({agent_id:a.agentId,native_store_id:a.nativeStoreId,session_key:a.sessionKey,session_id:a.sessionId,native_generation:a.nativeGeneration,entry_id:a.entryId,sequence:a.sequence,effective_parent_id:a.effectiveParentId,message_position:a.messagePosition,idempotency_key:a.idempotencyKey});return {advancement_id:t.advancementId,owner:{engine_id:t.owner.engineId,plugin_id:t.owner.pluginId},admission:{anchor:anchor(t.admission.anchor),logical_turn_id:t.admission.logicalTurnId,role:t.admission.role},terminal:anchor(t.terminal),delivered_messages_digest:t.deliveredMessagesDigest};}
export function coreBinding(b:AcceptedSourceBinding){const o=b.origin;return {source:coreSource(b.source),origin:{kind:o.kind,advancement_id:o.advancementId,captured_revision:o.capturedRevision,message_index:o.messageIndex,message_digest:o.messageDigest}};}
function hash(domain:string,fields:readonly (string|Buffer)[]):string{const h=createHash("sha256");for(const f of [domain,...fields]){const data=Buffer.from(f),size=Buffer.alloc(8);size.writeBigUInt64BE(BigInt(data.length));h.update(size).update(data);}return h.digest("hex");}
export function verifyMessage(s:RuntimeScope,raw:string,b:AcceptedSourceBinding):void{const index=Buffer.alloc(8);index.writeBigUInt64BE(BigInt(b.origin.messageIndex));const fields=[JSON.stringify(coreScope(s)),b.origin.advancementId,index,raw];if(b.source.entryId!==`accepted:${hash("om-accepted-source-id-v1",fields)}`||b.origin.messageDigest!==hash("om-accepted-message-digest-v1",fields))invalid();}
function observer(v:unknown,s:RuntimeScope):ObserverInput{
 const o=plainData(v,["scope","processingStart","expectedStageRevision","afterRevision","capturedRevision","target","messages","maxBytes"]);const scope=runtimeScope(o.scope);sameScope(scope,s);
 const processingStart=revision(o.processingStart),expectedStageRevision=revision(o.expectedStageRevision),afterRevision=revision(o.afterRevision),capturedRevision=revision(o.capturedRevision,true),maxBytes=bounded(o.maxBytes,8*1024*1024);
 if(BigInt(afterRevision)<BigInt(processingStart)||BigInt(capturedRevision)<=BigInt(afterRevision)||(expectedStageRevision==="0")!==(afterRevision===processingStart))invalid();
 const target=admissionDescriptor(o.target,scope as unknown as Data);if(Buffer.byteLength(JSON.stringify(target))>32768)invalid();
 let rawBytes=0;
 const messages=array(o.messages,4096).map((v,index)=>{const m=plainData(v,["rawJson","binding","position"]),rawJson=text(m.rawJson,4*1024*1024),b=binding(m.binding),p=position(m.position);rawBytes+=Buffer.byteLength(rawJson);if(!rawJson.startsWith("{")||!rawJson.endsWith("}")||b.origin.advancementId!==target.advancementId||b.origin.capturedRevision!==capturedRevision||b.origin.messageIndex!==String(index)||p.item!==capturedRevision||p.message!==String(index))invalid();verifyMessage(scope,rawJson,b);return Object.freeze({rawJson,binding:b,position:p});});
 if(!messages.length||rawBytes>4*1024*1024)invalid();
 const value={scope,processingStart,expectedStageRevision,afterRevision,capturedRevision,target,messages:Object.freeze(messages),maxBytes};
 const core={scope:coreScope(scope),processing_start:processingStart,expected_stage_revision:expectedStageRevision,after_revision:afterRevision,captured_revision:capturedRevision,target:coreTarget(target),messages:messages.map(m=>({raw_json:m.rawJson,binding:coreBinding(m.binding),position:m.position})),max_bytes:maxBytes};
 const targetDecimals=[target.admission.anchor,target.terminal].reduce((n,a)=>n+Number(a.sequence!==null)+Number(a.messagePosition!==null),0);
 const decimals=4+targetDecimals+messages.reduce((n,m)=>n+6+sourceDecimals(m.binding.source),0);
 if(Buffer.byteLength(JSON.stringify(core))-2*decimals>maxBytes)invalid();
 return Object.freeze(value);
}
function reflector(v:unknown,s:RuntimeScope):ReflectorInput{
 const r=plainData(v,["scope","processingStart","expectedStageRevision","after","upperRevision","limit","maxBytes","observations"]),scope=runtimeScope(r.scope);sameScope(scope,s);
 const processingStart=revision(r.processingStart),expectedStageRevision=revision(r.expectedStageRevision),after=r.after===null?null:coordinate(r.after),upperRevision=revision(r.upperRevision),limit=bounded(r.limit,64),maxBytes=bounded(r.maxBytes,2*1024*1024);
 if((expectedStageRevision==="0")!==(after===null)||(after!==null&&BigInt(after.revision)>BigInt(upperRevision)))invalid();
 let previous=after;const ids=new Set<string>();
 const observations=array(r.observations,limit).map(v=>{const o=plainData(v,["coordinate","record","contentDigest","bounds"]),c=coordinate(o.coordinate),record=memoryRecord(o.record),b=bounds(o.bounds);if(record.derivation.kind!=="observation"||ids.has(record.id)||(previous!==null&&compareCreation(c,previous)<=0)||BigInt(c.revision)>BigInt(upperRevision)||BigInt(b.start.item)<=BigInt(processingStart))invalid();for(const s of record.derivation.sources)if(!/^accepted:[a-f0-9]{64}$/.test(s.entryId)||!/^[a-f0-9]{64}$/.test(s.contentDigest)||s.parentEntryId!==null||s.sequence!==null)invalid();previous=c;ids.add(record.id);return Object.freeze({coordinate:c,record,contentDigest:digest(o.contentDigest),bounds:b});});
 if(!observations.length)invalid();
 const core={scope:coreScope(scope),processing_start:processingStart,expected_stage_revision:expectedStageRevision,after,upper_revision:upperRevision,limit,max_bytes:maxBytes,observations:observations.map(o=>({coordinate:o.coordinate,record:coreRecord(o.record),content_digest:o.contentDigest,bounds:o.bounds}))};
 const decimals=3+(after===null?0:2)+observations.reduce((n,o)=>n+10+recordDecimals(o.record),0);
 if(Buffer.byteLength(JSON.stringify(core))-2*decimals>maxBytes)invalid();
 return Object.freeze({scope,processingStart,expectedStageRevision,after,upperRevision,limit,maxBytes,observations:Object.freeze(observations)});
}
export function stageRequestFields(op:StageOperation):readonly string[]{switch(op){case"read_window_memory":return["processingStart","maxRecords","maxTextBytes","maxBytes"];case"read_stage_progress":return["processingStart","stage"]; case"prepare_observer":return["processingStart","maxBytes"];case"prepare_reflector":return["processingStart","limit","maxBytes"];case"commit_observer":case"commit_reflector":return["batchId","input","records"];case"read_source_binding":return["sourceId"];case"read_record_position":return["recordId"];}}
export function captureStageCommand(op:StageOperation,r:Data,s:RuntimeScope):Data{
 switch(op){case"read_window_memory":return{processingStart:revision(r.processingStart),maxRecords:bounded(r.maxRecords,64),maxTextBytes:bounded(r.maxTextBytes,64*1024),maxBytes:bounded(r.maxBytes,2*1024*1024)};
 case"read_stage_progress":if(r.stage!=="observer"&&r.stage!=="reflector")invalid();return{processingStart:revision(r.processingStart),stage:r.stage};
 case"prepare_observer":case"prepare_reflector":return{processingStart:revision(r.processingStart),maxBytes:bounded(r.maxBytes,op==="prepare_observer"?8*1024*1024:2*1024*1024),...(op==="prepare_reflector"?{limit:bounded(r.limit,64)}:{})};
 case"commit_observer":case"commit_reflector":return{batchId:id(r.batchId),input:op==="commit_observer"?observer(r.input,s):reflector(r.input,s),records:memoryRecords(r.records)};
 case"read_source_binding":return{sourceId:id(r.sourceId)};case"read_record_position":return{recordId:id(r.recordId)};}
}
export type StageReply = WindowMemory|StageProgress|ObserverInput|ReflectorInput|StageCommitResult|AcceptedSourceBinding|RecordPosition|null;
export function validateStageReply(op:StageOperation,v:unknown,c:Data,s:RuntimeScope):StageReply{
 if(op==="read_window_memory"){
 const m=plainData(v,["processingStart","revision","records"]),processingStart=revision(m.processingStart),rev=revision(m.revision);
 if(processingStart!==c.processingStart||BigInt(processingStart)>BigInt(rev))invalid();
 let previous:CreationCoordinate|null=null,textBytes=0;const ids=new Set<string>();
 const records=array(m.records,c.maxRecords as number).map(v=>{const o=plainData(v,["coordinate","record","contentDigest","bounds"]),p=coordinate(o.coordinate),record=memoryRecord(o.record),b=bounds(o.bounds);
 if(ids.has(record.id)||(previous!==null&&compareCreation(p,previous)<=0)||BigInt(p.revision)>BigInt(rev)||BigInt(b.end.item)>=BigInt(p.revision))invalid();
 previous=p;ids.add(record.id);textBytes+=Buffer.byteLength(record.text);
 return Object.freeze({coordinate:p,record,contentDigest:digest(o.contentDigest),bounds:b});});
 const value=Object.freeze({processingStart,revision:rev,records:Object.freeze(records)});
 const core={processing_start:processingStart,revision:rev,records:records.map(o=>({coordinate:o.coordinate,record:coreRecord(o.record),content_digest:o.contentDigest,bounds:o.bounds}))};
 const decimals=2+records.reduce((n,o)=>n+10+recordDecimals(o.record),0);
 if(textBytes>(c.maxTextBytes as number)||Buffer.byteLength(JSON.stringify(value))>(c.maxBytes as number)||Buffer.byteLength(JSON.stringify(core))-2*decimals>(c.maxBytes as number))invalid();
 return value;
 }
 if(op==="read_source_binding"){if(v===null)return null;const b=binding(v);if(b.source.entryId!==c.sourceId)invalid();return b;}
 if(op==="read_record_position"){if(v===null)return null;const p=plainData(v,["processingStart","bounds"]),processingStart=revision(p.processingStart),b=bounds(p.bounds);return Object.freeze({processingStart,bounds:b});}
 if(op==="prepare_observer"||op==="prepare_reflector"){if(v===null)return null;const i=op==="prepare_observer"?observer(v,s):reflector(v,s);if(i.processingStart!==c.processingStart||i.maxBytes!==c.maxBytes||(op==="prepare_reflector"&&("limit"in i?i.limit:null)!==c.limit))invalid();return i;}
 if(op==="commit_observer"||op==="commit_reflector"){
 const stage=op==="commit_observer"?"observer":"reflector",r=result(v,stage),i=c.input as ObserverInput|ReflectorInput,records=c.records as readonly MemoryRecord[];
 const expected:StageCursor="capturedRevision"in i?{stage:"observer",capturedRevision:i.capturedRevision}:{stage:"reflector",after:i.observations[i.observations.length-1].coordinate};
 if(r.stageRevision!==(BigInt(i.expectedStageRevision)+1n).toString()||!equal(r.cursor,expected)||!equal(r.recordIds,records.map(r=>r.id)))invalid();
 const floor="capturedRevision"in i?i.capturedRevision:i.observations[i.observations.length-1].coordinate.revision;if(BigInt(r.scopeRevision)<=BigInt(floor))invalid();return r;
 }
 return stageProgress(v,c.processingStart as string,c.stage as RecorderStage);
}
/** Shared full progress parser. No alternate projection cursor representation. */
export function stageProgress(v:unknown,expectedStart:string,expectedStage:RecorderStage):StageProgress{
 const p=plainData(v,["stage","processingStart","revision","cursor","lastBatchId","lastBatchDigest","lastResult"]);if(p.stage!==expectedStage||(p.stage!=="observer"&&p.stage!=="reflector"))invalid();
 const stage=p.stage,processingStart=revision(p.processingStart),rev=revision(p.revision),cur=cursor(p.cursor,stage),lastBatchId=optionalId(p.lastBatchId),lastBatchDigest=p.lastBatchDigest===null?null:digest(p.lastBatchDigest),lastResult=p.lastResult===null?null:result(p.lastResult,stage);
 if(processingStart!==expectedStart||(rev==="0"?(lastBatchId!==null||lastBatchDigest!==null||lastResult!==null):(lastBatchId===null||lastBatchDigest===null||lastResult===null||lastResult.stageRevision!==rev||!equal(lastResult.cursor,cur))))invalid();
 if(cur.stage==="observer"&&(BigInt(cur.capturedRevision)<BigInt(processingStart)||(rev==="0")!==(cur.capturedRevision===processingStart)))invalid();if(cur.stage==="reflector"&&(rev==="0")!==(cur.after===null))invalid();
 return Object.freeze({stage,processingStart,revision:rev,cursor:cur,lastBatchId,lastBatchDigest,lastResult});
}
