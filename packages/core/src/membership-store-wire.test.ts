import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { coreScope } from "./runtime-store-wire.ts";
import { coreHeader } from "./exact-record-wire.ts";
import type { ActiveMemorySnapshot, MaintenanceAttempt, MaintenanceProposal, RuntimeScope } from "./runtime-store.ts";
const scope:RuntimeScope={hostNamespace:"host",persistenceDomain:"domain",agentId:"agent",nativeStoreId:"native",sessionKey:"key",sessionId:"session",lineageId:"lineage",nativeGeneration:null,pluginScopeEpoch:"epoch"},scoped={databasePath:"/tmp/not-open-membership.sqlite",scope};
const header={scope,id:"o",kind:"observation" as const,createdRevision:"9007199254740995",appendOrdinal:"0",admittedClassification:{kind:"not_configured" as const},payloadDigest:`om-record-payload-v1-sha256:${"a".repeat(64)}`};
const p={segment:"1",item:"9007199254740993",message:"0",fragment:"0"},record={header,birthWindow:"0",bounds:{start:p,end:p},origin:"observer" as const};
const snapshot:ActiveMemorySnapshot={scope,processingStart:"0",cut:"9007199254740995",viewVersion:"9007199254740995",active:[record]};
// Independent fixed serde shape witness for the captured snapshot commitment.
function snapshotDigest(){const raw=(v:string)=>(JSON as typeof JSON & {rawJSON(v:string):unknown}).rawJSON(v);const value={scope:coreScope(scope),processing_start:0,cut:raw(snapshot.cut),view_version:raw(snapshot.viewVersion),active:[{header:{...coreHeader(header),created_revision:raw(header.createdRevision),append_ordinal:0},birth_window:0,bounds:{start:{segment:1,item:raw(p.item),message:0,fragment:0},end:{segment:1,item:raw(p.item),message:0,fragment:0}},origin:"observer"}]};const h=createHash("sha256");for(const v of ["om-maintenance-snapshot-v1",JSON.stringify(value)]){const b=Buffer.from(v),n=Buffer.alloc(8);n.writeBigUInt64BE(BigInt(b.length));h.update(n).update(b);}return h.digest("hex");}
const attempt:MaintenanceAttempt={scope,processingStart:"0",kind:"observation",id:"attempt",revision:"9007199254740993",triggerDigest:"b".repeat(64),snapshotDigest:snapshotDigest(),viewVersion:snapshot.viewVersion,cut:snapshot.cut};
const error=(code:string)=>({wireVersion:2,status:"error",code});
function wire(operation:string,result:unknown,s=scope){return JSON.stringify({wireVersion:2,status:"ok",operation,scope:s,result});}
const identity={pressure:"9007199254740995",target:"9007199254740993",renderer:"r",estimator:"e",policy:"p",operatorRetry:null};

test("membership wire captures exact ordered headers, scopes, nulls, bounded canonical integers and immutable snapshots",async()=>{
 let calls=0,touched=false,release!:()=>void;const wait=new Promise<void>(r=>{release=r;}),request={...scoped,scope:{...scope},snapshot:structuredClone(snapshot),kind:"observation" as const,attemptId:"attempt",identity:{...identity}};
 const store=createRuntimeStore(async json=>{calls++;const c=JSON.parse(json).command;await wait;assert.deepEqual(c.snapshot,snapshot);return wire("begin_maintenance",attempt);});
 const bads=[{...request,extra:1},{...request,get snapshot(){touched=true;return snapshot;}},new Proxy(request,{ownKeys(){touched=true;return[];}}),{...request,identity:{...identity,operatorRetry:undefined}},{...request,identity:{...identity,target:1}},{...request,identity:{...identity,target:"01"}},{...request,snapshot:{...snapshot,active:[,]}},{...request,snapshot:{...snapshot,active:[record,record]}},{...request,snapshot:{...snapshot,active:[{...record,header:{...header,id:"\ud800"}}]}}];
 for(const r of bads)assert.deepEqual(await store.beginMaintenance(r as any),error("INVALID_REQUEST"));assert.equal(calls,0);assert.equal(touched,false);
 const pending=store.beginMaintenance(request);(request.snapshot.active[0].header as any).id="changed";request.scope.sessionId="foreign";release();assert.equal((await pending).status,"ok");
 const result=[{record,state:"active",event:null},{record,state:"active",event:null}];assert.equal((await createRuntimeStore(()=>wire("read_memberships",result)).readMemberships({...scoped,processingStart:"0",cut:snapshot.cut,headers:[header,header]})).status,"ok");
 for(const mutate of [(r:any)=>{r.pop();},(r:any)=>{r[0].record.header.id="wrong";},(r:any)=>{delete r[0].event;},(r:any)=>{r[0].state="removed";},(r:any)=>{r[0].record.bounds.end.item=1;},(r:any)=>{r[0].record.origin="reflector";}]){const bad=structuredClone(result);mutate(bad);assert.deepEqual(await createRuntimeStore(()=>wire("read_memberships",bad)).readMemberships({...scoped,processingStart:"0",cut:snapshot.cut,headers:[header,header]}),error("INVALID_REPLY"));}
});
test("snapshot/begin/progress/failure replies bind exact commitments and all nine scopes",async()=>{
 const request={...scoped,snapshot,kind:"observation" as const,attemptId:"attempt",identity};
 assert.equal((await createRuntimeStore(()=>wire("begin_maintenance",attempt)).beginMaintenance(request)).status,"ok");
 for(const field of Object.keys(scope)){assert.deepEqual(await createRuntimeStore(()=>wire("begin_maintenance",{...attempt,scope:{...scope,[field]:"foreign"}})).beginMaintenance(request),error("INVALID_REPLY"));assert.deepEqual(await createRuntimeStore(()=>wire("begin_maintenance",attempt,{...scope,[field]:"foreign"})).beginMaintenance(request),error("INVALID_REPLY"));}
 for(const mutate of [(a:any)=>{a.id="other";},(a:any)=>{a.kind="reflection";},(a:any)=>{a.cut="9007199254740996";},(a:any)=>{a.viewVersion="0";},(a:any)=>{a.snapshotDigest="0".repeat(64);},(a:any)=>{a.revision=1;},(a:any)=>{delete a.scope.nativeGeneration;}]){const a=structuredClone(attempt);mutate(a);assert.deepEqual(await createRuntimeStore(()=>wire("begin_maintenance",a)).beginMaintenance(request),error("INVALID_REPLY"));}
 const r={...scoped,processingStart:"0",kind:"observation" as const,attemptId:"attempt"};
 for(const outcome of ["started","failed","completed","no_progress"] as const){const result={attempt,outcome,batchId:outcome==="started"||outcome==="failed"?null:"batch"};assert.equal((await createRuntimeStore(()=>wire("read_maintenance_attempt",result)).readMaintenanceAttempt(r)).status,"ok");assert.deepEqual(await createRuntimeStore(()=>wire("read_maintenance_attempt",{...result,batchId:result.batchId===null?"bad":null})).readMaintenanceAttempt(r),error("INVALID_REPLY"));}
 assert.deepEqual(await createRuntimeStore(()=>wire("fail_maintenance",{attempt:{...attempt,triggerDigest:"c".repeat(64)},outcome:"failed",batchId:null})).failMaintenance({...scoped,attempt}),error("INVALID_REPLY"));
 assert.deepEqual(await createRuntimeStore(()=>wire("read_active_memory_snapshot",{...snapshot,active:[{...record,birthWindow:"9007199254740995"}]})).readActiveMemorySnapshot({...scoped,processingStart:"0"}),error("INVALID_REPLY"));
 for(const code of ["UNEXAMINED_OBSERVATION","UNCHANGED_MAINTENANCE_TRIGGER","MAINTENANCE_CONFLICT","STALE_PROGRESS"]){assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(error(code))).beginMaintenance(request),error(code));}
});
test("batch replies require complete attempt/digest/body correspondence, never replay after unknown outcomes",async()=>{
 const proposal:MaintenanceProposal={attempt,snapshot,batchId:"batch",fullyRead:[],additions:[],changes:[]};
 const {maintenanceProposalDigest}=await import("./membership-store-wire.ts");
 const digest=maintenanceProposalDigest(proposal),batch={batchId:"batch",digest,attempt,beforeVersion:snapshot.viewVersion,afterVersion:snapshot.viewVersion,committedRevision:"9007199254740997",addedIds:[],changes:[],outcome:"no_progress"};
 assert.equal((await createRuntimeStore(()=>wire("publish_maintenance",batch)).publishMaintenance({...scoped,proposal})).status,"ok");
 for(const mutate of [(b:any)=>{b.digest="0".repeat(64);},(b:any)=>{b.attempt.revision="1";},(b:any)=>{b.batchId="other";},(b:any)=>{b.beforeVersion="0";},(b:any)=>{b.afterVersion=b.committedRevision;},(b:any)=>{b.addedIds=["other"];},(b:any)=>{b.outcome="completed";},(b:any)=>{b.committedRevision=9007199254740996;},(b:any)=>{b.changes=[{recordId:"o",action:{action:"restore",rationale:"wrong"}}];}]){const b=structuredClone(batch);mutate(b);assert.deepEqual(await createRuntimeStore(()=>wire("publish_maintenance",b)).publishMaintenance({...scoped,proposal}),error("INVALID_REPLY"));}
 assert.deepEqual(await createRuntimeStore(()=>wire("read_maintenance_batch",batch)).readMaintenanceBatch({...scoped,processingStart:"0",batchId:"batch",expectedDigest:"0".repeat(64)}),error("INVALID_REPLY"));
 let calls=0;assert.deepEqual(await createRuntimeStore(()=>{calls++;throw Error("unknown effect");}).publishMaintenance({...scoped,proposal}),error("NATIVE_FAILURE"));assert.equal(calls,1);
});

 test("membership event correspondence and cumulative metadata bounds are complete-or-refusal",async()=>{
 const result={record,state:"removed",event:{batchId:"batch",revision:"9007199254740996",ordinal:"0",action:{action:"remove",reason:"low_value",rationale:"protected decision",replacements:[]}}},request={...scoped,processingStart:"0",cut:"9007199254740997",headers:[header]};
 assert.equal((await createRuntimeStore(()=>wire("read_memberships",[result])).readMemberships(request)).status,"ok");
 for(const mutate of [(r:any)=>{r.event.ordinal="64";},(r:any)=>{r.event.revision=header.createdRevision;},(r:any)=>{r.event.revision="9007199254740998";},(r:any)=>{r.event.action.reason="other";},(r:any)=>{r.event.action.reason="superseded";},(r:any)=>{r.event.action.rationale=" ";},(r:any)=>{r.state="active";},(r:any)=>{r.event.action={action:"restore",rationale:"prior reset",replacements:[]};}]){const bad=structuredClone(result);mutate(bad);assert.deepEqual(await createRuntimeStore(()=>wire("read_memberships",[bad])).readMemberships(request),error("INVALID_REPLY"));}
 let called=false;const store=createRuntimeStore(()=>{called=true;return"{}";}),admittedClassification={kind:"classified" as const,catalogId:"catalog",labelIds:Array.from({length:128},(_,i)=>String(i).padEnd(1024,"x")),basis:"mixed" as const,explanation:null};
 const large=Array.from({length:128},(_,i)=>({...header,id:String(i),admittedClassification}));assert.deepEqual(await store.readMemberships({...request,headers:large}),error("INVALID_REQUEST"));assert.equal(called,false);
 });
