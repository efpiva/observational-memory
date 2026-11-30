import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { memoryRecord } from "./memory-record-wire.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import type { RuntimeScope } from "./runtime-store.ts";
const scope:RuntimeScope={hostNamespace:"host",persistenceDomain:"domain",agentId:"agent",nativeStoreId:"native",sessionKey:"key",sessionId:"session",lineageId:"lineage",nativeGeneration:null,pluginScopeEpoch:"epoch"};
const scoped={databasePath:"/tmp/not-opened-stage-wire.sqlite",scope};
const failure=(code:string)=>({wireVersion:3,status:"error",code});
const progress={stage:"observer",processingStart:"0",revision:"0",cursor:{stage:"observer",capturedRevision:"0"},lastBatchId:null,lastBatchDigest:null,lastResult:null};
const reply=(operation:string,result:unknown)=>JSON.stringify({wireVersion:3,status:"ok",operation,scope,result});
function record():MemoryRecord{return{id:"r",text:"protected",metadata:{sourceTime:{kind:"unix_millis",value:"9007199254740993"},eventTime:{kind:"unix_millis",value:"-9223372036854775808"},importance:"high",proposedClassification:{kind:"uncertain",catalogId:null,labelIds:[],basis:null,explanation:"unknown"},admittedClassification:{kind:"not_configured"},policyRevision:null,explanation:null},derivation:{kind:"reflection",observationIds:["o"]}};}

test("complete window-memory wire correlates scope/window/order/bounds and refuses every budget overflow",async()=>{
 const p={segment:"1",item:"1",message:"0",fragment:"0"};
 const entry={coordinate:{revision:"2",ordinal:"0"},record:record(),contentDigest:"a".repeat(64),bounds:{start:p,end:p}};
 const result={processingStart:"0",revision:"2",records:[entry]};
 const request={...scoped,processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152};
 const store=createRuntimeStore(()=>reply("read_window_memory",result));
 assert.deepEqual(await store.readWindowMemory(request),{wireVersion:3,status:"ok",scope,result});
 const empty={processingStart:"0",revision:"0",records:[]};
 assert.deepEqual(await createRuntimeStore(()=>reply("read_window_memory",empty)).readWindowMemory(request),{wireVersion:3,status:"ok",scope,result:empty});
 for(const field of Object.keys(scope)){
 const foreign={...scope,[field]:"foreign"};assert.deepEqual(await createRuntimeStore(()=>JSON.stringify({wireVersion:3,status:"ok",operation:"read_window_memory",scope:foreign,result})).readWindowMemory(request),failure("INVALID_REPLY"));
 }
 for(const mutate of [(r:any)=>{r.processingStart="1";},(r:any)=>{r.revision="1";},(r:any)=>{r.revision=2;},(r:any)=>{r.records.push(r.records[0]);},(r:any)=>{r.records[0].coordinate.ordinal="64";},(r:any)=>{r.records[0].coordinate.revision="0";},(r:any)=>{r.records[0].bounds.end.item="2";},(r:any)=>{r.records[0].bounds.start.item="0";},(r:any)=>{r.records[0].contentDigest="bad";},(r:any)=>{delete r.records[0].record.metadata.explanation;},(r:any)=>{r.hasMore=true;}]){
 const bad=structuredClone(result);mutate(bad);assert.deepEqual(await createRuntimeStore(()=>reply("read_window_memory",bad)).readWindowMemory(request),failure("INVALID_REPLY"));
 }
 assert.deepEqual(await store.readWindowMemory({...request,maxTextBytes:1}),failure("INVALID_REPLY"));
 assert.deepEqual(await store.readWindowMemory({...request,maxBytes:1}),failure("INVALID_REPLY"));
 const more={...result,records:[entry,{...entry,coordinate:{revision:"2",ordinal:"1"},record:{...record(),id:"second"}}]};
 assert.deepEqual(await createRuntimeStore(()=>reply("read_window_memory",more)).readWindowMemory({...request,maxRecords:1}),failure("INVALID_REPLY"));
 assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(failure("TOO_LARGE"))).readWindowMemory(request),failure("TOO_LARGE"));
});
test("window-memory request is strictly captured before awaits without generic selectors",async()=>{
 let calls=0,accessed=false,release!:()=>void;const wait=new Promise<void>(r=>{release=r;});
 const request={...scoped,scope:{...scope},processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152};
 const store=createRuntimeStore(async json=>{calls++;await wait;const c=JSON.parse(json).command;assert.equal(c.processingStart,"0");assert.equal(c.scope.lineageId,"lineage");return reply("read_window_memory",{processingStart:"0",revision:"0",records:[]});});
 for(const value of [{...request,processingStart:"01"},{...request,processingStart:0},{...request,maxRecords:65},{...request,maxRecords:1.5},{...request,maxTextBytes:65537},{...request,maxBytes:2097153},{...request,selector:"all"},{...request,get maxRecords(){accessed=true;return 64;}},new Proxy(request,{ownKeys(){accessed=true;return[];}})])assert.deepEqual(await store.readWindowMemory(value as any),failure("INVALID_REQUEST"));
 assert.equal(calls,0);assert.equal(accessed,false);
 const pending=store.readWindowMemory(request);request.processingStart="1";request.scope.lineageId="changed";release();assert.equal((await pending).status,"ok");
});

test("strict immutable record wire preserves all four tagged families and decimal metadata",()=>{
 const r=record();assert.deepEqual(memoryRecord(r),r);
 for(const derivation of [{kind:"reflection",observationIds:["o"]},{kind:"consolidated_observation",observationIds:["a","b"]},{kind:"consolidated_reflection",reflectionIds:["r1","r2"]},{kind:"observation",sources:[{entryId:"source",contentDigest:"digest",parentEntryId:null,sequence:"18446744073709551615",timestamp:{kind:"unix_millis",value:"9223372036854775807"}}]}])assert.deepEqual(memoryRecord({...r,derivation}).derivation,derivation);
 for(const mutate of [(r:any)=>{delete r.metadata.explanation;},(r:any)=>{r.metadata.eventTime.value=-1;},(r:any)=>{r.metadata.eventTime.value="-0";},(r:any)=>{r.metadata.sourceTime.value="01";},(r:any)=>{r.metadata.extra=true;},(r:any)=>{r.derivation.extra=[];},(r:any)=>{r.text="\ud800";}]){const bad=structuredClone(r);mutate(bad);assert.throws(()=>memoryRecord(bad));}
});
test("stage request validation snapshots strict data without invoking accessors, proxies or array holes",async()=>{
 let called=false,accessed=false;const store=createRuntimeStore(()=>{called=true;return"{}";});
 const request={...scoped,processingStart:"0",stage:"observer" as const};
 for(const input of [{...request,get stage(){accessed=true;return"observer";}},new Proxy(request,{ownKeys(){accessed=true;return[];}}),{...request,processingStart:0},{...request,scope:{...scope,nativeGeneration:undefined}},{...request,extra:1}])assert.deepEqual(await store.readStageProgress(input as any),failure("INVALID_REQUEST"));
 assert.equal(called,false);assert.equal(accessed,false);
 const hole=[,];assert.throws(()=>memoryRecord({...record(),derivation:{kind:"reflection",observationIds:hole}}));
});
test("progress reply is scope, stage, window and last-result bound, preserving explicit nulls",async()=>{
 const request={...scoped,processingStart:"0",stage:"observer" as const};
 assert.deepEqual(await createRuntimeStore(()=>reply("read_stage_progress",progress)).readStageProgress(request),{wireVersion:3,status:"ok",scope,result:progress});
 for(const mutate of [(r:any)=>{r.result.processingStart="1";},(r:any)=>{r.scope.nativeGeneration="foreign";},(r:any)=>{r.result.stage="reflector";},(r:any)=>{delete r.result.lastResult;},(r:any)=>{r.result.revision="1";},(r:any)=>{r.result.cursor.capturedRevision="1";},(r:any)=>{r.result.cursor.extra=true;}]){const bad=JSON.parse(reply("read_stage_progress",progress));mutate(bad);assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(bad)).readStageProgress(request),failure("INVALID_REPLY"));}
});
test("stage errors remain distinct fixed outcomes and uncertain transports never claim no save",async()=>{
 const request={...scoped,processingStart:"0",stage:"observer" as const};
 for(const code of ["STALE_PROGRESS","INVALID_CURSOR","BATCH_CONFLICT","CAPTURE_CONFLICT","STORAGE_FAILURE"])assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(failure(code))).readStageProgress(request),failure(code));
 assert.deepEqual(await createRuntimeStore(()=>{throw new Error("protected native diagnostic");}).readStageProgress(request),failure("NATIVE_FAILURE"));
 assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(failure("protected text"))).readStageProgress(request),failure("INVALID_REPLY"));
});
test("restored result bounds are accepted without relaxing original Reflector input bounds",async()=>{
 const p={segment:"1",item:"1",message:"0",fragment:"0"},b={start:p,end:p};
 const entry={coordinate:{revision:"2",ordinal:"0"},record:record(),contentDigest:"a".repeat(64),bounds:b};
 const memory={processingStart:"1",revision:"3",records:[entry]};
 assert.equal((await createRuntimeStore(()=>reply("read_window_memory",memory)).readWindowMemory({...scoped,processingStart:"1",maxRecords:64,maxTextBytes:65536,maxBytes:2097152})).status,"ok");
 assert.equal((await createRuntimeStore(()=>reply("read_record_position",{processingStart:"1",bounds:b})).readRecordPosition({...scoped,recordId:"r"})).status,"ok");
 const original={...record(),derivation:{kind:"observation",sources:[{entryId:`accepted:${"b".repeat(64)}`,contentDigest:"c".repeat(64),parentEntryId:null,sequence:null,timestamp:{kind:"unknown"}}]}};
 const input={scope,processingStart:"1",expectedStageRevision:"0",after:null,upperRevision:"3",limit:64,maxBytes:2097152,observations:[{...entry,record:original}]};
 let calls=0;assert.deepEqual(await createRuntimeStore(()=>{calls++;return"{}";}).commitReflector({...scoped,batchId:"not-rebased",input,records:[]} as any),failure("INVALID_REQUEST"));assert.equal(calls,0);
});
test("large stage progress and record positions stay canonical strings without Number conversion",async()=>{
 const start="9007199254740993",captured="9007199254740994",rev="9007199254740995",scopeRevision="9007199254740996";
 const r={stage:"observer",processingStart:start,revision:rev,cursor:{stage:"observer",capturedRevision:captured},lastBatchId:"batch",lastBatchDigest:"a".repeat(64),lastResult:{stageRevision:rev,scopeRevision,cursor:{stage:"observer",capturedRevision:captured},recordIds:["r"]}};
 const got=await createRuntimeStore(()=>reply("read_stage_progress",r)).readStageProgress({...scoped,processingStart:start,stage:"observer"});assert.equal(got.status,"ok");if(got.status==="ok")assert.deepEqual(got.result,r);
 const position={segment:"1",item:captured,message:"0",fragment:"0"},saved={processingStart:start,bounds:{start:position,end:position}};
 assert.deepEqual(await createRuntimeStore(()=>reply("read_record_position",saved)).readRecordPosition({...scoped,recordId:"r"}),{wireVersion:3,status:"ok",scope,result:saved});
});
