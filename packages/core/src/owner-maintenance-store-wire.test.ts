// Pure transport validation only. These callbacks are not persistence witnesses.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { captureRuntimeRequest } from "./runtime-store-wire.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
import { ownerSnapshotDigest } from "./owner-memory-wire.ts";
import { ownerMaintenanceComparisonDigest } from "./owner-maintenance-comparison.ts";
import { ownerMemoryIdentity } from "./owner-memory-view.ts";
const error = (code:string)=>({wireVersion:3,status:"error",code});
function fixture() {
  const c = ownerComparisonFixture(true), snapshot = {...c.snapshot,cut:"9",viewVersion:"3"};
  const attempt = {...c.proposal.attempt,revision:"1",cut:snapshot.cut,viewVersion:snapshot.viewVersion,snapshotDigest:ownerSnapshotDigest(snapshot)};
  const proposal = {...c.proposal,snapshot,attempt};
  const scoped = {databasePath:"/synthetic/memory.sqlite",scope:{...snapshot.owner,nativeGeneration:"source-generation"}};
  const identity = {pressure:"100",target:"1",renderer:"renderer",estimator:"estimator",policy:"policy",operatorRetry:null};
  const viewIdentity = ownerMemoryIdentity({owner:snapshot.owner,window:snapshot.window,cut:snapshot.cut,viewVersion:snapshot.viewVersion,snapshotDigest:attempt.snapshotDigest},snapshot);
  const digest = ownerMaintenanceComparisonDigest(viewIdentity,proposal);
  const batch = {batchId:proposal.batchId,digest,attempt,beforeVersion:snapshot.viewVersion,afterVersion:"10",committedRevision:"10",addedIds:proposal.additions.map(r=>r.id),changes:proposal.changes,outcome:"completed"};
  const reply = (operation:string,result:unknown)=>JSON.stringify({wireVersion:3,status:"ok",operation,scope:scoped.scope,result});
  return {c,snapshot,attempt,proposal,scoped,identity,digest,batch,reply};
}
test("owner storage codecs: all six replies bind exact source, owner, cut, identity and immutable proposal",async()=>{
  const f=fixture(), {scoped,snapshot,attempt,proposal,identity}=f;
  const cases = [
    ["readOwnerMemberships","read_owner_memberships",{...scoped,owner:snapshot.owner,window:"1",cut:"9",headers:snapshot.active.map(p=>p.header)},proposal.fullyRead],
    ["beginOwnerMaintenance","begin_owner_maintenance",{...scoped,snapshot,kind:"observation",attemptId:attempt.id,identity},attempt],
    ["readOwnerMaintenanceAttempt","read_owner_maintenance_attempt",{...scoped,owner:snapshot.owner,window:"1",kind:"observation",attemptId:attempt.id},{attempt,outcome:"started",batchId:null}],
    ["failOwnerMaintenance","fail_owner_maintenance",{...scoped,attempt},{attempt,outcome:"failed",batchId:null}],
    ["publishOwnerMaintenance","publish_owner_maintenance",{...scoped,proposal,expectedComparedDigest:f.digest},f.batch],
    ["readOwnerMaintenanceBatch","read_owner_maintenance_batch",{...scoped,owner:snapshot.owner,window:"1",batchId:proposal.batchId,expectedDigest:f.digest},f.batch],
  ] as const;
  for(const [method,op,input,result] of cases) {
    const valid=f.reply(op,result);
    assert.equal((await (createRuntimeStore(()=>valid)[method] as (v:unknown)=>Promise<any>)(input)).status,"ok",op);
    for(const mutate of [(r:any)=>r.operation="read_checkpoint",(r:any)=>r.scope.nativeGeneration="other",(r:any)=>r.extra=true,(r:any)=>{ if(Array.isArray(r.result))r.result[0].record.header.owner.agentId="other";else (r.result.attempt??r.result).owner.agentId="other"; }]) {
      const r=JSON.parse(valid);mutate(r);
      assert.deepEqual(await (createRuntimeStore(()=>JSON.stringify(r))[method] as (v:unknown)=>Promise<any>)(input),error("INVALID_REPLY"),op);
    }
    for(const malformed of [valid.replace('"wireVersion":3','"wireVersion":3,"wireVersion":3'),valid.replace('"result":','"result":null,"result":'),valid.replace('"window":"1"','"window":"1","win\\u0064ow":"1"')]) {
      assert.deepEqual(await (createRuntimeStore(()=>malformed)[method] as (v:unknown)=>Promise<any>)(input),error("INVALID_REPLY"),op);
    }
  }
});
test("owner storage: receipt substitutions, progress outcome/batch and version relations refuse",async()=>{
  const f=fixture(), req={...f.scoped,proposal:f.proposal,expectedComparedDigest:f.digest};
  for(const mutate of [(b:any)=>b.digest="0".repeat(64),(b:any)=>b.addedIds.reverse(),(b:any)=>b.attempt.cut="8",(b:any)=>b.attempt.snapshotDigest="0".repeat(64),(b:any)=>b.beforeVersion="0",(b:any)=>b.afterVersion="9",(b:any)=>b.committedRevision="9",(b:any)=>b.outcome="no_progress",(b:any)=>b.changes=[{recordId:"history",action:{action:"restore",rationale:"forged"}}]]) {
    const batch=structuredClone(f.batch);mutate(batch);
    assert.deepEqual(await createRuntimeStore(()=>f.reply("publish_owner_maintenance",batch)).publishOwnerMaintenance(req),error("INVALID_REPLY"));
  }
  for(const result of [{attempt:f.attempt,outcome:"completed",batchId:null},{attempt:f.attempt,outcome:"failed",batchId:"batch"},{attempt:f.attempt,outcome:"started",batchId:null}])assert.deepEqual(await createRuntimeStore(()=>f.reply("fail_owner_maintenance",result)).failOwnerMaintenance({...f.scoped,attempt:f.attempt}),error("INVALID_REPLY"));
  const p={...f.proposal,fullyRead:[],additions:[],changes:[]}, batch={...f.batch,addedIds:[],outcome:"no_progress",afterVersion:f.snapshot.viewVersion};
  const viewIdentity=ownerMemoryIdentity({owner:f.snapshot.owner,window:"1",cut:"9",viewVersion:"3",snapshotDigest:f.attempt.snapshotDigest},f.snapshot), digest=ownerMaintenanceComparisonDigest(viewIdentity,p);
  assert.equal((await createRuntimeStore(()=>f.reply("publish_owner_maintenance",{...batch,digest})).publishOwnerMaintenance({...f.scoped,proposal:p,expectedComparedDigest:digest})).status,"ok");
});
test("owner storage: cut-specific future membership is allowed only for lookup, preserving historical event or exact null",async()=>{
  const f=fixture(), request={...f.scoped,owner:f.snapshot.owner,window:"1",cut:"1",headers:[f.snapshot.active[0].header]}, membership={record:f.snapshot.active[0],state:"not_yet_in_window",event:null};
  assert.equal((await createRuntimeStore(()=>f.reply("read_owner_memberships",[membership])).readOwnerMemberships(request)).status,"ok");
  const event={batchId:"removed",revision:"4",ordinal:"0",action:{action:"remove",reason:"low_value",rationale:"synthetic removal",replacements:[]}};
  const removed={...membership,state:"removed",event};
  assert.equal((await createRuntimeStore(()=>f.reply("read_owner_memberships",[removed])).readOwnerMemberships({...request,cut:"9"})).status,"ok");
  assert.deepEqual(await createRuntimeStore(()=>f.reply("read_owner_memberships",[{...removed,event:null}])).readOwnerMemberships({...request,cut:"9"}),error("INVALID_REPLY"));
  assert.deepEqual(await createRuntimeStore(()=>f.reply("read_owner_memberships",[{...membership,event}])).readOwnerMemberships(request),error("INVALID_REPLY"));
  assert.throws(()=>captureRuntimeRequest("publish_owner_maintenance",{...f.scoped,proposal:{...f.proposal,fullyRead:[membership]},expectedComparedDigest:f.digest}));
});
test("owner storage: immutable pre-await requests, null readback and unknown outcomes never reissue",async()=>{
  const f=fixture(), request=structuredClone({...f.scoped,proposal:f.proposal,expectedComparedDigest:f.digest});let captured="",calls=0,release!:(v:string)=>void;
  const store=createRuntimeStore(json=>{calls++;captured=json;return new Promise<string>(resolve=>{release=resolve;});});
  const pending=store.publishOwnerMaintenance(request);
  (request.proposal.additions[0] as {text:string}).text="mutated";request.scope.nativeGeneration="mutated";request.expectedComparedDigest="0".repeat(64);
  assert.equal(JSON.parse(captured).command.proposal.additions[0].text,"new text");
  release(f.reply("publish_owner_maintenance",f.batch));assert.equal((await pending).status,"ok");assert.equal(calls,1);
  const read={...f.scoped,owner:f.snapshot.owner,window:"1",batchId:f.batch.batchId,expectedDigest:f.digest};
  assert.equal((await createRuntimeStore(()=>f.reply("read_owner_maintenance_batch",null)).readOwnerMaintenanceBatch(read)).status,"ok");
  calls=0;assert.deepEqual(await createRuntimeStore(()=>{calls++;throw Error("unknown effect");}).publishOwnerMaintenance({...f.scoped,proposal:f.proposal,expectedComparedDigest:f.digest}),error("NATIVE_FAILURE"));assert.equal(calls,1);
  for (const mutate of [(r:any)=>r.identity.pressure=100,(r:any)=>r.identity.measuredTokens="123",(r:any)=>r.snapshot.owner.sessionId="foreign",(r:any)=>r.snapshot.cut="01",(r:any)=>r.snapshot.window=1]) {
    const request=structuredClone({...f.scoped,snapshot:f.snapshot,kind:"observation" as const,attemptId:"other",identity:f.identity});mutate(request);
    assert.throws(()=>captureRuntimeRequest("begin_owner_maintenance",request));
  }
  const begin={...f.scoped,snapshot:f.snapshot,kind:"observation" as const,attemptId:"other",identity:f.identity};
  const configuredOnly=captureRuntimeRequest("begin_owner_maintenance",{...begin,identity:{...f.identity,pressure:"200"}});
  assert.deepEqual(JSON.parse(configuredOnly.json).command.identity,{...f.identity,pressure:"200"});
  for(const mutate of [(a:any)=>a.window="2",(a:any)=>a.cut="8",(a:any)=>a.viewVersion="2",(a:any)=>a.snapshotDigest="0".repeat(64),(a:any)=>a.kind="reflection",(a:any)=>a.id="other"]) {
    const attempt=structuredClone(f.attempt);mutate(attempt);
    assert.deepEqual(await createRuntimeStore(()=>f.reply("begin_owner_maintenance",attempt)).beginOwnerMaintenance({...begin,attemptId:f.attempt.id}),error("INVALID_REPLY"));
  }
  calls=0;const refused=createRuntimeStore(()=>{calls++;return JSON.stringify(error("UNCHANGED_MAINTENANCE_TRIGGER"));});
  assert.deepEqual(await refused.beginOwnerMaintenance({...f.scoped,snapshot:f.snapshot,kind:"observation",attemptId:"other",identity:f.identity}),error("UNCHANGED_MAINTENANCE_TRIGGER"));assert.equal(calls,1);
  assert.deepEqual(await refused.beginOwnerMaintenance({...f.scoped,snapshot:f.snapshot,kind:"observation",attemptId:"other",identity:{...f.identity,operatorRetry:"not-authority"}}),error("INVALID_REQUEST"));assert.equal(calls,1);
});
