import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "./test-fixtures/sqlite-subprocess.ts";
import { loadNativeBinding } from "./bridge.ts";
import { createRuntimeStore, maintenanceProposalDigest } from "./runtime-store.ts";
import type { RuntimeResult, RuntimeScope, MemoryRecord, ObserverInput, MaintenanceKind, MaintenanceProposal, ActiveMemorySnapshot, RecordMembership } from "./runtime-store.ts";
const addonPath=fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url));
const fixturePath=fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture",import.meta.url));
const raw=createRequire(import.meta.url)(addonPath) as {runtimeStoreCommand(r:string):Promise<string>};
const store=loadNativeBinding(addonPath).runtimeStore;
const error=(code:string)=>({wireVersion:3,status:"error",code});
function ok<T>(r:RuntimeResult<T>):T{assert.equal(r.status,"ok",JSON.stringify(r));if(r.status!=="ok")throw Error("expected success");return r.result;}
function nonnull<T>(r:T|null):T{assert.notEqual(r,null);return r!;}
const identity={pressure:"9007199254740995",target:"9007199254740993",renderer:"renderer",estimator:"estimator",policy:"policy",operatorRetry:null};
function capture(databasePath:string,scope:RuntimeScope,id:string){const anchor={agentId:scope.agentId,nativeStoreId:scope.nativeStoreId,sessionKey:scope.sessionKey,sessionId:scope.sessionId,nativeGeneration:scope.nativeGeneration,entryId:"entry",sequence:null,effectiveParentId:null,messagePosition:null,idempotencyKey:null},messagesJson='[{"role":"user","content":"evidence","timestamp":9007199254740993}]';return{databasePath,scope,captureFormat:"delivered-messages-json-v1" as const,messagesJson,target:{advancementId:id,owner:{engineId:"engine",pluginId:null},admission:{anchor,logicalTurnId:id,role:"user" as const},terminal:anchor,deliveredMessagesDigest:{scheme:"delivered-messages-json-v1-sha256" as const,value:createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex")}}};}
function observed(id:string,input:ObserverInput):MemoryRecord{return{id,text:'protected é "evidence"',metadata:{sourceTime:input.messages[0].binding.source.timestamp,eventTime:{kind:"unix_millis",value:"-9223372036854775808"},importance:"high",proposedClassification:{kind:"uncertain",catalogId:null,labelIds:[],basis:null,explanation:"pending"},admittedClassification:{kind:"classified",catalogId:"catalog",labelIds:["label"],basis:"mixed",explanation:null},policyRevision:null,explanation:null},derivation:{kind:"observation",sources:[input.messages[0].binding.source]}};}
async function fixture(large=false){
 const dir=mkdtempSync(join(tmpdir(),"om-membership-")),databasePath=join(dir,"memory.sqlite"),locator={hostNamespace:"host",agentId:"agent",nativeStoreId:"native",sessionKey:"key",sessionId:"session"};
 const acquired=await store.acquire({databasePath,locator,nativeGeneration:null});assert.equal(acquired.status,"ok");if(acquired.status!=="ok")throw Error();const scope=acquired.scope,scoped={databasePath,scope};
 if(large){const db=new DatabaseSync(databasePath);db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n);db.close();}
 ok(await store.capture(capture(databasePath,scope,"seed")));
 const input=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608}))),observations=[observed("o1",input),observed("o2",input)];
 ok(await store.commitObserver({...scoped,batchId:"original-observations",input,records:observations}));
 return{dir,databasePath,locator,scope,scoped,observations,clean(){rmSync(dir,{recursive:true,force:true});}};
}
async function reflect(f:Awaited<ReturnType<typeof fixture>>,empty=false){const input=nonnull(ok(await store.prepareReflector({...f.scoped,processingStart:"0",limit:64,maxBytes:2097152})));const records:MemoryRecord[]=empty?[]:[{...f.observations[0],id:"r1",derivation:{kind:"reflection",observationIds:["o1"]}},{...f.observations[0],id:"r2",derivation:{kind:"reflection",observationIds:["o2"]}}];ok(await store.commitReflector({...f.scoped,batchId:"original-reflections",input,records}));return records;}
async function begin(f:Awaited<ReturnType<typeof fixture>>,kind:MaintenanceKind,id:string,window="0"){const snapshot=ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:window}));const attempt=ok(await store.beginMaintenance({...f.scoped,snapshot,kind,attemptId:id,identity:{...identity,operatorRetry:id}}));return{snapshot,attempt};}
async function inventory(f:Awaited<ReturnType<typeof fixture>>,snapshot:ActiveMemorySnapshot,ids:readonly string[]):Promise<readonly RecordMembership[]>{const headers=[];for(const recordId of ids)headers.push(nonnull(ok(await store.readRecordHeader({...f.scoped,recordId,upperRevision:snapshot.cut,maxBytes:1048576})).header));return ok(await store.readMemberships({...f.scoped,processingStart:snapshot.processingStart,cut:snapshot.cut,headers}));}
function proposal(base:Awaited<ReturnType<typeof begin>>,batchId:string,fullyRead:readonly RecordMembership[],additions:readonly MemoryRecord[]=[],changes:MaintenanceProposal["changes"]=[]):MaintenanceProposal{return{...base,batchId,fullyRead,additions,changes};}

test("actual addon projection state binds fresh, captured, clean-empty, large-cut, reset and payload-independent metadata",async()=>{
 const dir=mkdtempSync(join(tmpdir(),"om-projection-")),databasePath=join(dir,"memory.sqlite"),locator={hostNamespace:"host",agentId:"agent",nativeStoreId:"native",sessionKey:"key",sessionId:"session"};
 try{
  const acquired=await store.acquire({databasePath,locator,nativeGeneration:null});assert.equal(acquired.status,"ok");if(acquired.status!=="ok")throw Error();
  const scope=acquired.scope,scoped={databasePath,scope},fresh=ok(await store.readProjectionState(scoped));
  assert.deepEqual(fresh.checkpoint,{start:"0",current:"0"});assert.equal(fresh.snapshot.cut,"0");assert.deepEqual(fresh.snapshot.active,[]);assert.equal(fresh.observer.revision,"0");assert.equal(fresh.reflector.revision,"0");
  const db=new DatabaseSync(databasePath);db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n);db.close();
  ok(await store.capture(capture(databasePath,scope,"seed")));
  const captured=ok(await store.readProjectionState(scoped));assert.equal(captured.snapshot.cut,"9007199254740993");assert.deepEqual(captured.observer,fresh.observer);assert.deepEqual(captured.checkpoint,fresh.checkpoint);
  const input=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608})));ok(await store.commitObserver({...scoped,batchId:"observed",input,records:[observed("one",input)]}));
  const reflected=nonnull(ok(await store.prepareReflector({...scoped,processingStart:"0",limit:64,maxBytes:2097152})));ok(await store.commitReflector({...scoped,batchId:"clean-empty",input:reflected,records:[]}));
  const state=ok(await store.readProjectionState(scoped));assert.equal(state.snapshot.cut,"9007199254740995");assert.equal(state.checkpoint.current,"9007199254740993");assert.deepEqual(state.reflector.lastResult?.recordIds,[]);assert.notEqual(state.reflector.revision,"0");
  assert.deepEqual(state.observer,ok(await store.readStageProgress({...scoped,processingStart:"0",stage:"observer"})));assert.deepEqual(state.reflector,ok(await store.readStageProgress({...scoped,processingStart:"0",stage:"reflector"})));assert.deepEqual(state.snapshot,ok(await store.readActiveMemorySnapshot({...scoped,processingStart:"0"})));
  ok(await store.capture(capture(databasePath,scope,"later")));const later=ok(await store.readProjectionState(scoped));assert.equal(later.snapshot.cut,"9007199254740996");assert.deepEqual(later.observer,state.observer);assert.deepEqual(later.snapshot.active,state.snapshot.active);
  const space={formatVersion:1 as const,protocol:"openai-compatible" as const,provider:"p",model:"m",profileVersion:"v",dimensions:2,endpointDigest:`om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`,textRecipe:"raw-text-json-string-v1" as const};
  ok(await store.putVectors({...scoped,space,items:[{header:state.snapshot.active[0].header,inputDigest:`om-embedding-input-v1-sha256:${"a".repeat(64)}`,values:[1,0]}]}));
  const before=ok(await store.readProjectionState(scoped));
  const corrupt=new DatabaseSync(databasePath);corrupt.exec("UPDATE records SET payload='not json'; UPDATE admission_targets SET messages_json='not json',payload='not json'; UPDATE sources SET binding='not json'; UPDATE source_bindings SET origin='not json'; UPDATE vectors SET vector_bytes=x'ff'");corrupt.close();
  const bytes=readFileSync(databasePath);assert.deepEqual(ok(await store.readProjectionState(scoped)),before);assert.deepEqual(readFileSync(databasePath),bytes);assert.equal((await store.readWindowMemory({...scoped,processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152})).status,"error");
  assert.equal((await store.resetLocator({databasePath,locator})).status,"ok");const reset=ok(await store.readProjectionState(scoped));assert.deepEqual(reset.checkpoint,{start:later.snapshot.cut,current:later.snapshot.cut});assert.deepEqual(reset.snapshot.active,[]);assert.equal(reset.observer.revision,"0");assert.equal(reset.reflector.revision,"0");assert.deepEqual(ok(await store.readStageProgress({...scoped,processingStart:"0",stage:"reflector"})),state.reflector);assert.deepEqual(ok(await store.readActiveMemorySnapshot({...scoped,processingStart:"0"})).active,state.snapshot.active);
  for(const key of Object.keys(scope)){const foreign={...scope,[key]:"foreign"};assert.equal((await store.readProjectionState({databasePath,scope:foreign})).status,"error");const reply=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath,command:{operation:"read_projection_state",scope:foreign}})));assert.equal(reply.status,"error");}
  for(const extra of [{processingStart:"0"},{cut:"0"}])assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath,command:{operation:"read_projection_state",scope,...extra}}))),error("INVALID_REQUEST"));
  ok(await store.retire(scoped));assert.deepEqual(await store.readProjectionState(scoped),error("RETIRED_SCOPE"));
 }finally{rmSync(dir,{recursive:true,force:true});}
});

test("actual addon projection state refuses corrupt progress, headers, positions and batch integrity without partial results",async()=>{
 for(const mutation of ["DELETE FROM stage_progress WHERE stage='observer'","DELETE FROM stage_progress WHERE stage='reflector'","UPDATE scopes SET processed_through=0","UPDATE stage_progress SET cursor='{}' WHERE stage='reflector'","UPDATE stage_progress SET last_result='{}' WHERE stage='observer'","UPDATE records SET admitted_classification='{}'","UPDATE record_positions SET bounds='{}'"]){
  const f=await fixture();try{const db=new DatabaseSync(f.databasePath);db.exec(mutation);db.close();const bytes=readFileSync(f.databasePath);assert.equal((await store.readProjectionState(f.scoped)).status,"error",mutation);assert.deepEqual(readFileSync(f.databasePath),bytes);}finally{f.clean();}
 }
 const f=await fixture();try{await reflect(f,true);const base=await begin(f,"observation","corrupt-batch"),parents=await inventory(f,base.snapshot,["o1"]);ok(await store.publishMaintenance({...f.scoped,proposal:proposal(base,"removed",parents,[],[{recordId:"o1",action:{action:"remove",reason:"low_value",rationale:"bounded witness",replacements:[]}}])}));const db=new DatabaseSync(f.databasePath);db.exec("UPDATE maintenance_batches SET result='{}'");db.close();assert.equal((await store.readProjectionState(f.scoped)).status,"error");}finally{f.clean();}
});

test("actual addon both-kind membership lifecycle: exact large commitments, ancestry, remove/restore, cursors and readback",async()=>{
 const f=await fixture(true);try{
  await reflect(f);const cursors=await Promise.all((["observer","reflector"] as const).map(stage=>store.readStageProgress({...f.scoped,processingStart:"0",stage})));
  for(const kind of ["observation","reflection"] as const){
   const ids=kind==="observation"?["o1","o2"]:["r1","r2"],base=await begin(f,kind,`begin-${kind}`),fullyRead=await inventory(f,base.snapshot,ids);
   assert.equal(base.attempt.snapshotDigest.length,64);assert.ok(BigInt(base.snapshot.cut)>9007199254740992n);
   const added:MemoryRecord={...f.observations[0],id:`c-${kind}`,derivation:kind==="observation"?{kind:"consolidated_observation",observationIds:ids}:{kind:"consolidated_reflection",reflectionIds:ids}};
   const p=proposal(base,`batch-${kind}`,fullyRead,[added],ids.map(recordId=>({recordId,action:{action:"remove",reason:"superseded",rationale:"exact retained representative",replacements:[added.id]}})));
   const digest=maintenanceProposalDigest(p),batch=ok(await store.publishMaintenance({...f.scoped,proposal:p}));assert.equal(batch.digest,digest);assert.equal(batch.outcome,"completed");
   assert.deepEqual(ok(await store.readMaintenanceBatch({...f.scoped,processingStart:"0",batchId:p.batchId,expectedDigest:digest})),batch);
   assert.deepEqual(ok(await store.publishMaintenance({...f.scoped,proposal:p})),batch);
   assert.deepEqual(await store.publishMaintenance({...f.scoped,proposal:{...p,changes:p.changes.map(c=>({...c,action:{...c.action,rationale:"changed"}}))}}),error("MAINTENANCE_CONFLICT"));
   assert.deepEqual(await store.readMaintenanceBatch({...f.scoped,processingStart:"0",batchId:p.batchId,expectedDigest:"0".repeat(64)}),error("MAINTENANCE_CONFLICT"));
   assert.deepEqual(ok(await store.readMaintenanceAttempt({...f.scoped,processingStart:"0",kind,attemptId:base.attempt.id})),{attempt:base.attempt,outcome:"completed",batchId:p.batchId});
   const snapshot=ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}));assert.ok(!snapshot.active.some(r=>r.header.id===ids[0]));const c=snapshot.active.find(r=>r.header.id===added.id)!;
   const projection=ok(await store.readProjectionState(f.scoped));assert.deepEqual(projection.snapshot,snapshot);assert.equal(projection.checkpoint.start,"0");
   assert.equal(c.origin,"maintenance");assert.deepEqual(c.bounds,fullyRead[0].record.bounds);
   const bound=nonnull(ok(await store.readRecordBound({...f.scoped,header:c.header,upperRevision:snapshot.cut,maxBytes:2097152})));assert.deepEqual(bound.record,added);
   const removed=await inventory(f,snapshot,[ids[1],ids[0],ids[1]]);assert.deepEqual(removed.map(m=>m.record.header.id),[ids[1],ids[0],ids[1]]);assert.ok(removed.every(m=>m.state==="removed"&&m.event?.batchId===p.batchId));assert.equal(removed[0].event?.ordinal,"1");
   const restore=await begin(f,kind,`restore-${kind}`),restored=proposal(restore,`restore-batch-${kind}`,await inventory(f,restore.snapshot,[ids[0]]),[],[{recordId:ids[0],action:{action:"restore",rationale:"prior supersession needs retained original"}}]);ok(await store.publishMaintenance({...f.scoped,proposal:restored}));
   const current=ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}));assert.deepEqual(ok(await store.readProjectionState(f.scoped)).snapshot,current);const original=current.active.find(r=>r.header.id===ids[0])!;assert.deepEqual(original,fullyRead[0].record);
   // Nontrivial existing event participates in the next native serde commitment.
   const next=await begin(f,kind,`event-${kind}`),eventInputs=await inventory(f,next.snapshot,[ids[1]]),eventProposal=proposal(next,`event-batch-${kind}`,eventInputs,[],[{recordId:ids[1],action:{action:"restore",rationale:"retain second old evidence"}}]);assert.equal(ok(await store.publishMaintenance({...f.scoped,proposal:eventProposal})).digest,maintenanceProposalDigest(eventProposal));
  }
  assert.deepEqual(await Promise.all((["observer","reflector"] as const).map(stage=>store.readStageProgress({...f.scoped,processingStart:"0",stage}))),cursors);
  assert.equal(ok(await store.prepareReflector({...f.scoped,processingStart:"0",limit:64,maxBytes:2097152})),null);
 }finally{f.clean();}
});

test("actual addon MM-001, clean-empty and inherited examination; archived parents and old bounds through existing APIs",async()=>{
 const f=await fixture();try{
  const base=await begin(f,"observation","before-examination"),parents=await inventory(f,base.snapshot,["o1","o2"]),added:MemoryRecord={...f.observations[0],id:"co1",derivation:{kind:"consolidated_observation",observationIds:["o1","o2"]}},p=proposal(base,"unexamined",parents,[added]);
  assert.deepEqual(await store.publishMaintenance({...f.scoped,proposal:p}),error("UNEXAMINED_OBSERVATION"));
  assert.deepEqual(await store.publishMaintenance({...f.scoped,proposal:proposal(base,"unexamined-remove",parents.slice(0,1),[],[{recordId:"o1",action:{action:"remove",reason:"low_value",rationale:"no bypass",replacements:[]}}])}),error("UNEXAMINED_OBSERVATION"));
  await reflect(f,true);ok(await store.publishMaintenance({...f.scoped,proposal:p}));
  const reset=await store.resetLocator({databasePath:f.databasePath,locator:f.locator});assert.equal(reset.status,"ok");const window=ok(await store.readCheckpoint(f.scoped)).start;assert.equal(window,"1");
  assert.deepEqual(ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:window})).active,[]);
  const archived=await begin(f,"observation","archived",window),old=await inventory(f,archived.snapshot,["o1","co1"]);assert.ok(old.every(m=>m.state==="archived_by_reset"));
  const consolidation:MemoryRecord={...added,id:"co2",derivation:{kind:"consolidated_observation",observationIds:["o1","co1"]}};
  const restore=proposal(archived,"archived-inherited",old,[consolidation],[{recordId:"o1",action:{action:"restore",rationale:"explicit retained evidence from prior reset"}}]);ok(await store.publishMaintenance({...f.scoped,proposal:restore}));
  const memory=ok(await store.readWindowMemory({...f.scoped,processingStart:window,maxRecords:64,maxTextBytes:65536,maxBytes:2097152}));assert.deepEqual(memory.records.map(r=>r.record.id),["o1","co2"]);assert.equal(memory.records[0].bounds.start.item,window);assert.equal(memory.records[1].bounds.start.item,window);
  assert.equal(nonnull(ok(await store.readRecordPosition({...f.scoped,recordId:"o1"}))).processingStart,"0");const position=nonnull(ok(await store.readRecordPosition({...f.scoped,recordId:"co2"})));assert.equal(position.processingStart,window);assert.deepEqual(position.bounds,memory.records[1].bounds);
  const pre=ok(await store.readWindowMemory({...f.scoped,processingStart:"0",maxRecords:64,maxTextBytes:65536,maxBytes:2097152}));assert.ok(pre.records.some(r=>r.record.id==="co1"));
  assert.equal(ok(await store.prepareReflector({...f.scoped,processingStart:window,limit:64,maxBytes:2097152})),null);
 }finally{f.clean();}
 const unexamined=await fixture();try{await store.resetLocator({databasePath:unexamined.databasePath,locator:unexamined.locator});const b=await begin(unexamined,"observation","old-unexamined","1"),parents=await inventory(unexamined,b.snapshot,["o1","o2"]),p=proposal(b,"refused-archive",parents,[{...unexamined.observations[0],id:"bad",derivation:{kind:"consolidated_observation",observationIds:["o1","o2"]}}]);assert.deepEqual(await store.publishMaintenance({...unexamined.scoped,proposal:p}),error("UNEXAMINED_OBSERVATION"));}finally{unexamined.clean();}
});

test("actual addon unchanged triggers, exact failure, no-progress and view staleness versus unrelated capture/vector writes",async()=>{
 const f=await fixture();try{
  await reflect(f,true);const base=await begin(f,"observation","fail");
  assert.deepEqual(ok(await store.failMaintenance({...f.scoped,attempt:base.attempt})),{attempt:base.attempt,outcome:"failed",batchId:null});
  assert.deepEqual(ok(await store.readMaintenanceProgress({...f.scoped,processingStart:"0",kind:"observation"})),{attempt:base.attempt,outcome:"failed",batchId:null});
  const redone=ok(await store.beginMaintenance({...f.scoped,snapshot:ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"})),kind:"observation",attemptId:"redone",identity:{...identity,operatorRetry:"fail"}}));
  assert.equal(redone.triggerDigest,base.attempt.triggerDigest);assert.ok(BigInt(redone.revision)>BigInt(base.attempt.revision));
  assert.deepEqual(await store.failMaintenance({...f.scoped,attempt:base.attempt}),error("MAINTENANCE_CONFLICT"));
  const valid=await begin(f,"reflection","unrelated");ok(await store.capture(capture(f.databasePath,f.scope,"later")));
  const h=valid.snapshot.active[0].header,space={formatVersion:1 as const,protocol:"openai-compatible" as const,provider:"p",model:"m",profileVersion:"v",dimensions:2,endpointDigest:`om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`,textRecipe:"raw-text-json-string-v1" as const};
  ok(await store.putVectors({...f.scoped,space,items:[{header:h,inputDigest:`om-embedding-input-v1-sha256:${"a".repeat(64)}`,values:[1,0]}]}));
  const p=proposal(valid,"empty",[]),batch=ok(await store.publishMaintenance({...f.scoped,proposal:p}));assert.equal(batch.outcome,"no_progress");assert.equal(batch.beforeVersion,batch.afterVersion);assert.equal(batch.digest,maintenanceProposalDigest(p));
  const stale=await begin(f,"observation","stale"),newInput=nonnull(ok(await store.prepareObserver({...f.scoped,processingStart:"0",maxBytes:8388608})));ok(await store.commitObserver({...f.scoped,batchId:"later-original",input:newInput,records:[observed("o3",newInput)]}));
  assert.deepEqual(await store.publishMaintenance({...f.scoped,proposal:proposal(stale,"stale-batch",[])}),error("STALE_PROGRESS"));
  assert.equal(ok(await store.readMaintenanceAttempt({...f.scoped,processingStart:"0",kind:"observation",attemptId:"fail"})),null,"reclaimed unpublished attempt IDs are absent, never mistaken for a receipt");
 }finally{f.clean();}
});

for (const mutation of ["UPDATE maintenance_attempts SET outcome='failed',batch_id=NULL", "DELETE FROM maintenance_attempts"]) {
 test(`actual addon legacy committed batch refuses inconsistent receipt reclaim: ${mutation}`, async () => {
  const f = await fixture();
  try {
   const base = await begin(f, "reflection", "committed"), p = proposal(base, "independent-batch-id", []);
   const batch = ok(await store.publishMaintenance({ ...f.scoped, proposal: p }));
   assert.equal(batch.outcome, "no_progress");
   const db = new DatabaseSync(f.databasePath);
   const original = db.prepare("SELECT result FROM maintenance_batches").all();
   db.exec(mutation); db.close();
   const bytes = readFileSync(f.databasePath);
   const snapshot = ok(await store.readActiveMemorySnapshot({ ...f.scoped, processingStart: "0" }));
   assert.deepEqual(await store.beginMaintenance({ ...f.scoped, snapshot, kind: "reflection", attemptId: "duplicate", identity: { ...identity, operatorRetry: "committed" } }), error("INVALID_STORED_DATA"));
   assert.equal(ok(await store.readMaintenanceAttempt({ ...f.scoped, processingStart: "0", kind: "reflection", attemptId: "duplicate" })), null);
   assert.deepEqual(ok(await store.readMaintenanceBatch({ ...f.scoped, processingStart: "0", batchId: p.batchId, expectedDigest: batch.digest })), batch);
   assert.deepEqual(readFileSync(f.databasePath), bytes);
   const after = new DatabaseSync(f.databasePath);
   assert.deepEqual(after.prepare("SELECT result FROM maintenance_batches").all(), original); after.close();
  } finally { f.clean(); }
 });
}

test("actual addon membership reads are readonly under a separate reserved writer, reject schema10 and honor retirement",async()=>{
 const schemaVersion=loadNativeBinding(addonPath).getBindingInfo().storeSchemaVersion;
 const f=await fixture();let child:ReturnType<typeof spawn>|undefined,closed:Promise<void>|undefined,lines:ReturnType<typeof createInterface>|undefined;
 try{
  const base=await begin(f,"observation","reserved");child=spawn(fixturePath,["reserved",f.databasePath],{stdio:["pipe","pipe","pipe"]});closed=new Promise((resolve,reject)=>{child!.once("close",code=>code===0?resolve():reject(Error("fixture failed")));child!.once("error",reject);});lines=createInterface({input:child.stdout!});await new Promise<void>((resolve,reject)=>{lines!.on("line",s=>{if(s==="LOCKED")resolve();});child!.once("error",reject);child!.once("close",()=>reject(Error("closed early")));});
  const bytes=readFileSync(f.databasePath);ok(await store.readProjectionState(f.scoped));ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}));await inventory(f,base.snapshot,["o2","o1","o2"]);ok(await store.readMaintenanceProgress({...f.scoped,processingStart:"0",kind:"observation"}));ok(await store.readMaintenanceAttempt({...f.scoped,processingStart:"0",kind:"observation",attemptId:"reserved"}));assert.equal(ok(await store.readMaintenanceBatch({...f.scoped,processingStart:"0",batchId:"absent",expectedDigest:"a".repeat(64)})),null);assert.deepEqual(readFileSync(f.databasePath),bytes);
  assert.deepEqual(await store.failMaintenance({...f.scoped,attempt:base.attempt}),error("STORAGE_FAILURE"));child.stdin!.end("release\n");await closed;lines.close();child=undefined;
  const db=new DatabaseSync(f.databasePath);db.exec("PRAGMA user_version=10");db.close();const old=readFileSync(f.databasePath);assert.deepEqual(await store.readProjectionState(f.scoped),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(await store.failMaintenance({...f.scoped,attempt:base.attempt}),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(readFileSync(f.databasePath),old);const restore=new DatabaseSync(f.databasePath);restore.exec(`PRAGMA user_version=${schemaVersion}`);restore.close();
  ok(await store.retire(f.scoped));assert.deepEqual(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}),error("RETIRED_SCOPE"));assert.deepEqual(await store.failMaintenance({...f.scoped,attempt:base.attempt}),error("RETIRED_SCOPE"));
  const retired=new DatabaseSync(f.databasePath);for(const table of ["maintenance_batches","maintenance_attempts","membership_events","maintenance_examination"])assert.equal(retired.prepare(`SELECT count(*) AS n FROM ${table}`).get()?.n,0);retired.close();
 }finally{child?.stdin?.end("release\n");await closed;lines?.close();f.clean();}
});

test("actual addon rejects nested foreign scope before database opening and caller mutation cannot alter pending publication",async()=>{
 const f=await fixture();try{
  await reflect(f,true);const base=await begin(f,"observation","owned"),parents=await inventory(f,base.snapshot,["o1","o2"]),p=proposal(base,"owned-batch",parents,[{...f.observations[0],id:"owned",derivation:{kind:"consolidated_observation",observationIds:["o1","o2"]}}]),saved=structuredClone(p),digest=maintenanceProposalDigest(saved);
  const request={...f.scoped,scope:{...f.scope},proposal:structuredClone(p)},pending=store.publishMaintenance(request);(request.proposal.additions[0] as any).text="mutated";(request.proposal.attempt.scope as any).sessionId="foreign";request.scope.lineageId="foreign";assert.equal(ok(await pending).digest,digest);
  for(const key of Object.keys(f.scope)){
   const bad=structuredClone(saved) as any;bad.snapshot.scope[key]="foreign";
   const reply=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath:join(f.dir,"absent","never-open.sqlite"),command:{operation:"publish_maintenance",scope:f.scope,proposal:bad}})));assert.deepEqual(reply,error("INVALID_REQUEST"));
  }
  const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"begin_maintenance",scope:f.scope,snapshot:base.snapshot,kind:"observation",attemptId:"bad",identity}};
  for(const mutate of [(r:any)=>{delete r.command.identity.operatorRetry;},(r:any)=>{r.command.identity.target=1;},(r:any)=>{r.command.snapshot.active[0].birthWindow="01";},(r:any)=>{delete r.command.snapshot.scope.nativeGeneration;},(r:any)=>{r.command.snapshot.active[0].header.extra=true;}]){const bad=structuredClone(wire);mutate(bad);assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(bad))),error("INVALID_REQUEST"));}
  const exact=ok(await store.readActiveMemorySnapshot({...f.scoped,processingStart:"0"}));assert.ok(exact.active.some(r=>r.header.id==="owned"));
 }finally{f.clean();}
});
