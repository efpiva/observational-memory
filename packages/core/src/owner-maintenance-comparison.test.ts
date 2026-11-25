import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadNativeBinding } from "./bridge.ts";
import { createHash } from "node:crypto";
import { compareOwnerMaintenance, ownerMaintenanceComparisonDigest } from "./owner-maintenance-comparison.ts";
import { coreOwnerProposal } from "./owner-maintenance-wire.ts";
import { coreOwnerMemoryIdentity } from "./owner-memory-view.ts";
import { ownerSnapshotDigest } from "./owner-memory-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
const error = (code:string)=>({ wireVersion:1,status:"error",code });
// Fake summaries test only consumer correlation/arithmetic, never canonical bytes.
function reply(c = ownerComparisonFixture()) {
  const s = c.snapshot, identity = { owner:s.owner,window:s.window,cut:s.cut,viewVersion:s.viewVersion,snapshotDigest:ownerSnapshotDigest(s) };
  const before = { textSha256:"a".repeat(64),emittedBytes:400,estimatedTokens:100,selectedIds:["history","live"] }, hypotheticalAfter = c.proposal.additions.length ? { ...before,emittedBytes:800,estimatedTokens:200,selectedIds:["history","live","pending-z","pending-a"] } : before;
  return { wireVersion:1,status:"owner_compared",result:{ identity,proposalDigest:ownerMaintenanceComparisonDigest(identity,c.proposal),targetTokens:c.targetTokens,rendererVersion:"om-owner-memory-jsonl-v1",estimatorVersion:"utf8-ceil-div4-v1",before,hypotheticalAfter,beforeExcess:99,afterExcess:hypotheticalAfter.estimatedTokens-1,noWorse:hypotheticalAfter.estimatedTokens<=100 } };
}
test("owner comparison consumer: complete mixed inventory, no-op and worsening success; NUL digest framing and immutable capture",async()=>{
  for (const additions of [false,true]) {
    const c = ownerComparisonFixture(additions), expected = reply(c);
    assert.equal(expected.result.proposalDigest,createHash("sha256").update(Buffer.from("om-owner-maintenance-comparison-proposal-v1\0")).update(historicalCoreJson([coreOwnerMemoryIdentity(expected.result.identity),coreOwnerProposal(c.proposal)])).digest("hex"));
    const encoded = JSON.stringify(expected);
    let release!: (v:string)=>void, sent = "";
    const pending = compareOwnerMaintenance(json=>{ sent=json; return new Promise<string>(resolve=>{release=resolve;}); },c);
    assert.ok(sent); (c.bodies[0].record as {text:string}).text="mutation";
    (c.snapshot.owner as {sessionId:string}).sessionId="foreign";
    release(encoded); const result = await pending;
    assert.equal(result.status,"owner_compared"); if (result.status!=="owner_compared") assert.fail(JSON.stringify(result));
    assert.equal(result.result.noWorse,!additions); assert.ok(Object.isFrozen(result.result.identity.owner)); assert.equal(JSON.parse(sent).bodies[0].record.text,"history 雪\n");
    assert.equal(JSON.parse(sent).operation,"compare_owner_maintenance"); assert.ok(!("scope" in JSON.parse(sent)));
  }
});
test("owner comparison consumer: forged binding, selected order, digest, arithmetic, duplicate and wrong-operation replies fail closed",async()=>{
  const c = ownerComparisonFixture(true), good = reply(c);
  for (const mutate of [
    (r:any)=>{r.status="compared";}, (r:any)=>{r.result.identity.window="2";}, (r:any)=>{r.result.identity.owner.sessionId="foreign";},
    (r:any)=>{r.result.proposalDigest="0".repeat(64);}, (r:any)=>{r.result.rendererVersion="om-memory-jsonl-v1";}, (r:any)=>{r.result.targetTokens="2";},
    (r:any)=>{r.result.before.selectedIds.reverse();}, (r:any)=>{r.result.hypotheticalAfter.selectedIds.reverse();}, (r:any)=>{r.result.before.estimatedTokens++;},
    (r:any)=>{r.result.afterExcess++;}, (r:any)=>{r.result.noWorse=true;}, (r:any)=>{r.result.detail="protected";},
  ]) { const r=structuredClone(good); mutate(r); assert.deepEqual(await compareOwnerMaintenance(()=>JSON.stringify(r),c),error("INVALID_REPLY")); }
  const encoded = JSON.stringify(good);
  assert.deepEqual(await compareOwnerMaintenance(()=>encoded.replace('"wireVersion":1','"wireVersion":1,"wireVersion":1'),c),error("INVALID_REPLY"));
  const unchanged = ownerComparisonFixture(), bad = structuredClone(reply(unchanged)); bad.result.hypotheticalAfter={...bad.result.hypotheticalAfter,textSha256:"0".repeat(64)};
  assert.deepEqual(await compareOwnerMaintenance(()=>JSON.stringify(bad),unchanged),error("INVALID_REPLY"));
});
test("owner comparison loader facade reuses prepareMemoryView with its bound receiver",async()=>{
  const dir=mkdtempSync(join(tmpdir(),"om-owner-compare-test-"));
  try {
    const path=join(dir,"receiver.cjs"), info={apiVersion:36,coreVersion:"0.1.0",storeSchemaVersion:23,admissionWireVersion:1,recordingWireVersion:1,jsonWireVersion:1,sourceWireVersion:1,stageWireVersion:3,runtimeStoreWireVersion:3,workWireVersion:1,memoryViewWireVersion:1,historicalFragmentWireVersion:1};
    writeFileSync(path,`const addon=module.exports={getBindingInfo:()=>(${JSON.stringify(info)}),historicalFragmentCommand(){},prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate(){},runtimeStoreCommand(){},prepareStageCandidate(){},prepareSourceFields(){},inspectJson(){},readAdmission(){},createRecorder(){},createWorkCoordinator(){},prepareMemoryView(json){if(this!==addon||JSON.parse(json).operation!=="compare_owner_maintenance")throw Error("receiver");return '${JSON.stringify(error("CANNOT_FIT"))}';}};`);
    assert.deepEqual(await loadNativeBinding(path).compareOwnerMaintenance(ownerComparisonFixture()),error("CANNOT_FIT"));
  } finally { rmSync(dir,{recursive:true,force:true}); }
});
test("owner comparison capture: aggregate repeated inventories and support are bounded before native",async()=>{
  const c=ownerComparisonFixture(true,64,65536); let calls=0;
  assert.deepEqual(await compareOwnerMaintenance(()=>{calls++;return "{}";},c),error("CANNOT_FIT")); assert.equal(calls,0);
});
test("owner comparison consumer: lossless decimal target above safe integer keeps zero excess",async()=>{
  const c={...ownerComparisonFixture(),targetTokens:"9007199254740993"}, good=reply(c); good.result.beforeExcess=0;good.result.afterExcess=0;
  const r=await compareOwnerMaintenance(json=>{assert.equal(JSON.parse(json).targetTokens,c.targetTokens);return JSON.stringify(good);},c);
  assert.equal(r.status,"owner_compared");
});
test("owner comparison capture: strict proposal/owner/support/target inputs refuse before invocation and fixed errors do not leak",async()=>{
  let calls=0; const c=ownerComparisonFixture(true), noNative=()=>{calls++;return "{}";};
  for (const mutate of [
    (c:any)=>{c.proposal.scope={};}, (c:any)=>{delete c.proposal.fullyRead[0].event;}, (c:any)=>{c.proposal.fullyRead[0].event={batchId:"b",revision:"2",ordinal:"0",action:{action:"restore",rationale:"x"}};},
    (c:any)=>{c.proposal.attempt.window="2";}, (c:any)=>{c.proposal.attempt.owner.nativeGeneration=null;}, (c:any)=>{c.proposal.snapshot={...c.proposal.snapshot,cut:"3"};},
    (c:any)=>{c.supportBodies.pop();}, (c:any)=>{c.supportBodies[0]=c.supportBodies[1];}, (c:any)=>{c.proposal.changes=[{recordId:"history",action:{action:"restore",rationale:"x"}}];},
    (c:any)=>{c.proposal.fullyRead[0].state="removed";}, (c:any)=>{c.proposal.additions[0].derivation.observationIds=["history","missing"];},
  ]) { const bad=structuredClone(c); mutate(bad); assert.deepEqual(await compareOwnerMaintenance(noNative,bad),error("INVALID_REQUEST")); }
  for (const targetTokens of ["0","01","9223372036854775808",0,null]) assert.deepEqual(await compareOwnerMaintenance(noNative,{...c,targetTokens} as any),error("INVALID_REQUEST"));
  assert.equal(calls,0);
  assert.deepEqual(await compareOwnerMaintenance(()=>{throw Error("protected");},c),error("NATIVE_FAILURE"));
  assert.deepEqual(await compareOwnerMaintenance(()=>JSON.stringify(error("CANNOT_FIT")),c),error("CANNOT_FIT"));
});
