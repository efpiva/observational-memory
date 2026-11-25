import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { prepareInstalledReflectorCandidate } from "./recording-bridge.ts";
import { captureInstalledReflector } from "./owner-reflector-candidate.ts";
import type { InstalledReflectorCandidateRequest, InstalledReflectorCandidateResult } from "./owner-reflector-candidate.ts";
import { coreOwnerHeader } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord, OwnerRecordHeader } from "./installed-stage-wire.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
const addon=fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url));
const native=loadNativeBinding(addon);
const raw=createRequire(import.meta.url)(addon) as {prepareInstalledReflectorCandidate(s:unknown):Promise<{reply:string;recorder:any}>;createRecorder(s:string):Promise<any>;prepareStageCandidate(s:string):Promise<string>};
const owner={hostNamespace:"host",persistenceDomain:"local",agentId:"agent",nativeStoreId:"store",sessionKey:"key",sessionId:"session",lineageId:"lineage",pluginScopeEpoch:"epoch"};
const nc={kind:"not_configured" as const},unsafe="9007199254740993";
function seal(b:BoundOwnerRecord) {
  const h=b.header as any;
  h.payloadDigest=`om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(b.record)).digest("hex")}`;
  const unsigned=coreOwnerHeader(b.header);unsigned.integrity_digest="";
  h.integrityDigest=createHash("sha256").update("om-owner-record-integrity-v1\0").update(historicalCoreJson(unsigned)).digest("hex");
}
function body(id:string,i:number):BoundOwnerRecord {
  const source={entryId:`${i===0?"historical":"accepted"}:${String(i+1).repeat(64)}`,contentDigest:"a".repeat(64),parentEntryId:null,sequence:null,timestamp:{kind:"unix_millis" as const,value:unsafe}};
  const origin=i===0?{kind:"historical_event" as const,importId:"import",snapshotDigest:"b".repeat(64),ordinal:"0"}:
    {kind:"accepted" as const,delivery:{source,origin:{kind:"accepted_delivery" as const,advancementId:"arrival",capturedRevision:"1",messageIndex:"0",messageDigest:source.contentDigest}}};
  const b:BoundOwnerRecord={header:{owner:{...owner},birthWindow:unsafe,createdAtMs:unsafe,id,kind:"observation",createdRevision:unsafe,appendOrdinal:String(i),admittedClassification:nc,payloadDigest:"",integrityDigest:"",lineage:[{kind:"terminal",reference:{scope:{...owner,nativeGeneration:i===0?null:"live-generation"},source,origin}}]},
    record:{id,text:` exact ${id}\n🌱 `,metadata:{sourceTime:source.timestamp,eventTime:{kind:"unix_millis",value:"9223372036854775807"},importance:"high",proposedClassification:nc,admittedClassification:nc,policyRevision:null,explanation:null},derivation:{kind:"observation",sources:[source]}}};
  seal(b);return b;
}
function prior(b:BoundOwnerRecord) {
  const h=b.header,m=b.record.metadata;
  return {id:h.id,recordKind:h.kind,text:b.record.text,sourceTime:m.sourceTime,eventTime:m.eventTime,importance:m.importance,classification:m.admittedClassification,
    headerBinding:{birthWindow:h.birthWindow,createdRevision:h.createdRevision,appendOrdinal:h.appendOrdinal,payloadDigest:h.payloadDigest,integrityDigest:h.integrityDigest}};
}
function input():InstalledReflectorCandidateRequest {
  const bodies=[body("historical",0),body("live",1)],orientationOnly=prior(body("orientation-only",2));
  return {stage:"installed_reflector",expected:{owner:{...owner},activeWindow:unsafe},page:{binding:{owner:{...owner},activeWindow:unsafe},expectedRevision:"0",after:null,upperGraphRevision:"9007199254740995",sourceCut:{descriptor:{scope:{...owner,nativeGeneration:null},importId:"import",sourceFormat:"synthetic-history",snapshotDigest:"b".repeat(64),expectedEventCount:"1",expectedEncodedBytes:"64"},observerRevision:unsafe},limit:64,maxBytes:2097152,headers:bodies.map(b=>b.header),frontier:{kind:"blocked",at:{revision:"9007199254740995",ordinal:"0"}}},bodies,
    ownerOrientation:{purpose:"bounded_orientation",identity:{owner:{...owner},window:unsafe,cut:"9007199254740994",viewVersion:"0",snapshotDigest:"c".repeat(64)},selected:[prior(bodies[0]),orientationOnly]},classificationMode:"not_configured",maxOutputBytes:2097152};
}
function candidate(r:InstalledReflectorCandidateResult) {assert.equal(r.status,"candidate");if(r.status!=="candidate")assert.fail(JSON.stringify(r));return r;}
const proposal=(ids=["historical","live"])=>JSON.stringify({outcome:"complete",records:[{text:" draft ",importance:"high",proposedClassification:{state:"not_configured"},supportingObservationIds:ids}]});
const error=(code:string)=>({wireVersion:1,status:"error",code});

test("owner Reflector: actual mixed-origin addon pair preserves unsafe scalars, exact overlap and frozen table through finish",async()=>{
  const r=input(),c=candidate(await native.prepareInstalledReflectorCandidate(r));
  assert.equal(native.getBindingInfo().apiVersion,36);assert.equal(native.getBindingInfo().stageWireVersion,3);
  assert.equal(c.wireVersion,3);assert.equal(c.stage,"installed_reflector");assert.equal("registerFullReads" in c.recorder,false);
  assert.deepEqual(c.recorderRequest.binding,captureInstalledReflector(r).binding);
  assert.equal(c.recorderRequest.binding.owner.activeWindow,unsafe);
  assert.equal(c.ownerOrientationBinding.identity.cut,"9007199254740994");
  assert.equal(c.ownerOrientationBinding.selected[0].headerBinding.createdRevision,unsafe);
  const b=JSON.parse(c.body);assert.equal(b.observations.length,2);assert.equal(b.orientation.length,1);
  assert.equal(b.observations[0].sourceTime.value,unsafe);assert.equal(b.observations[0].eventTime.value,"9223372036854775807");
  assert.ok(!c.body.includes("live-generation"));assert.ok(!c.body.includes("lineage"));
  assert.equal(c.requestBytes,Buffer.byteLength(c.systemPrompt)+Buffer.byteLength(c.body)+Buffer.byteLength(JSON.stringify(c.tools)));
  assert.deepEqual(await c.recorder.preflight(["live","historical"]),{wireVersion:1,status:"ok"});
  assert.equal((await c.recorder.preflight(["orientation-only"])).status,"error");
  assert.equal((await c.recorder.submit(proposal(["live","historical"]))).status,"complete");
  const f=await c.recorder.finish("clean");assert.equal(f.status,"draft");if(f.status!=="draft")assert.fail();
  assert.equal(f.wireVersion,3);assert.equal(f.stage,"installed_reflector");assert.deepEqual(f.binding,c.recorderRequest.binding);
  assert.deepEqual(f.records[0].observations,[{index:"1",id:"live",recordKind:"observation"},{index:"0",id:"historical",recordKind:"observation"}]);
  assert.equal("scope" in f,false);assert.equal("scope" in f.records[0].observations[0],false);
  assert.deepEqual(await c.recorder.finish("clean"),error("CLOSED"));
  await assert.rejects(raw.createRecorder(JSON.stringify({wireVersion:1,stage:"installed_reflector",binding:c.recorderRequest.binding})),/INVALID_REQUEST/);
  assert.deepEqual(await native.createRecorder(c.recorderRequest as any),error("INVALID_REQUEST"));
  const envelope=await raw.prepareInstalledReflectorCandidate(captureInstalledReflector(r).json);
  assert.equal(JSON.parse(envelope.reply).stage,"installed_reflector");envelope.recorder.abandon();
});

test("owner Reflector: native preparation uses the stage wire cap, not the recorder submission cap",async()=>{
  const r=structuredClone(input()) as any,b=r.bodies[1],sessionKey="k".repeat(1024);
  r.expected.owner.sessionKey=sessionKey;r.page.binding.owner.sessionKey=sessionKey;r.page.sourceCut.descriptor.scope.sessionKey=sessionKey;b.header.owner.sessionKey=sessionKey;
  const reference=b.header.lineage[0].reference;
  b.header.lineage=Array.from({length:128},(_,i)=>{
    const source={...reference.source,entryId:`accepted:${i.toString(16).padStart(64,"0")}`};
    return {kind:"terminal",reference:{...reference,scope:{...reference.scope,sessionKey},source,
      origin:{kind:"accepted",delivery:{source,origin:reference.origin.delivery.origin}}}};
  });
  b.record.derivation.sources=b.header.lineage.map((e:any)=>e.reference.source);seal(b);
  r.bodies=[b];r.page.headers=[b.header];r.ownerOrientation.identity.owner.sessionKey=sessionKey;r.ownerOrientation.selected=[];
  const captured=captureInstalledReflector(r);assert.ok(Buffer.byteLength(captured.json)>512*1024);
  const c=candidate(await native.prepareInstalledReflectorCandidate(r));assert.equal(c.recorderRequest.binding.observationIds.length,1);c.recorder.abandon();
});

test("owner Reflector: resolving compact native indices cannot exceed the expanded TS output ceiling",async()=>{
  const r=structuredClone(input()) as any;
  r.bodies=Array.from({length:8},(_,i)=>body(`${i}${"x".repeat(1023)}`,i));r.page.headers=r.bodies.map((b:any)=>b.header);r.ownerOrientation.selected=[];
  const c=candidate(await native.prepareInstalledReflectorCandidate(r)),ids=c.recorderRequest.binding.observationIds;
  const record={text:"v",importance:"high",proposedClassification:{state:"not_configured"},supportingObservationIds:ids};
  const submission=JSON.stringify({outcome:"complete",records:Array(60).fill(record)});
  assert.ok(Buffer.byteLength(submission)<512*1024);assert.equal((await c.recorder.submit(submission)).status,"complete");
  assert.deepEqual(await c.recorder.finish("clean"),error("TOO_LARGE"));assert.deepEqual(await c.recorder.finish("clean"),error("CLOSED"));
});

test("owner Reflector: absent, clean empty, incomplete, rejection and nonclean terminals stay distinct",async()=>{
  for(const [submission,ending,status] of [[undefined,"clean","no_submission"],[JSON.stringify({outcome:"complete",records:[]}),"clean","draft"],[JSON.stringify({outcome:"incomplete"}),"clean","incomplete"],[JSON.stringify({outcome:"cannot_fit"}),"clean","cannot_fit"],[proposal(["orientation-only"]),"clean","rejected"],[proposal(),"failure","withheld"],[proposal(),"cancelled","withheld"],[proposal(),"length","withheld"],[proposal(),"nonterminal","withheld"]] as const) {
    const c=candidate(await native.prepareInstalledReflectorCandidate(input()));
    if(submission!==undefined)await c.recorder.submit(submission);
    const f=await c.recorder.finish(ending);assert.equal(f.status,status);
    assert.equal(f.binding.owner.activeWindow,unsafe);if(f.status==="draft")assert.deepEqual(f.records,[]);
  }
  const c=candidate(await native.prepareInstalledReflectorCandidate(input()));await c.recorder.submit(proposal());await c.recorder.submit(proposal(["orientation-only"]));
  assert.equal((await c.recorder.finish("clean")).status,"rejected");
});

test("owner Reflector: capture survives caller mutation; stale bodies/headers and bounded requests fail closed",async()=>{
  const r=input(),original=structuredClone(r),pending=native.prepareInstalledReflectorCandidate(r);
  (r.bodies[0].record as any).text="replaced";(r.expected as any).activeWindow="1";(r.ownerOrientation.selected as any[]).length=0;
  const c=candidate(await pending);assert.deepEqual(c.recorderRequest.binding,captureInstalledReflector(original).binding);c.recorder.abandon();
  for(const change of [(r:any)=>r.bodies[0].record.text="changed",(r:any)=>r.bodies[0].header.createdAtMs="1",(r:any)=>r.page.headers.reverse(),(r:any)=>r.ownerOrientation.selected[0].text="changed",(r:any)=>r.expected.owner.agentId="other",(r:any)=>r.page.sourceCut.descriptor.scope.agentId="other",(r:any)=>r.bodies.pop(),(r:any)=>r.page.headers.length=0]) {
    const r=structuredClone(input());change(r);assert.deepEqual(await native.prepareInstalledReflectorCandidate(r),error("INVALID_REQUEST"));
  }
  assert.deepEqual(await native.prepareInstalledReflectorCandidate({...input(),maxOutputBytes:1}),error("CANNOT_FIT"));
  assert.throws(()=>raw.prepareInstalledReflectorCandidate("x".repeat(8*1024*1024+1)),/CANNOT_FIT/);
  assert.throws(()=>raw.prepareInstalledReflectorCandidate(1),/INVALID_REQUEST/);
  const badScalar=structuredClone(input());(badScalar.expected as any).activeWindow=9007199254740993;
  assert.deepEqual(await native.prepareInstalledReflectorCandidate(badScalar),error("INVALID_REQUEST"));
  const wire=captureInstalledReflector(input()).json;
  const changedBody=JSON.parse(wire);changedBody.bodies[0].record.text="substituted";
  await assert.rejects(raw.prepareInstalledReflectorCandidate(JSON.stringify(changedBody)),/INVALID_REFERENCE/);
  await assert.rejects(raw.prepareInstalledReflectorCandidate(wire.replace('"wireVersion":3','"wireVersion":2')),/INCOMPATIBLE_WIRE/);
  await assert.rejects(raw.prepareInstalledReflectorCandidate(wire.replace('"stage":"installed_reflector"','"stage":"reflector"')),/INVALID_REQUEST/);
  await assert.rejects(raw.prepareInstalledReflectorCandidate(wire.replace(`"activeWindow":"${unsafe}"`,`"activeWindow":${unsafe}`)),/INVALID_REQUEST/);
});

function holder(reply:()=>unknown,counts:{disposed:number},wait?:Promise<unknown>):any {
  return {abandon(){counts.disposed++;},preflight(){return wait??Promise.resolve({reply:JSON.stringify({wireVersion:1,status:"ok"}),recorder:holder(reply,counts)});},
    submit(){return Promise.resolve({reply:JSON.stringify({wireVersion:1,status:"complete",count:1}),recorder:holder(reply,counts)});},
    finish(){return Promise.resolve({reply:JSON.stringify(reply()),recorder:null});}};
}
test("owner Reflector: invalid candidate, native error and late abandoned continuations dispose accessible holders",async()=>{
  const captured=captureInstalledReflector(input()),e=await raw.prepareInstalledReflectorCandidate(captured.json);e.recorder.abandon();
  const valid=JSON.parse(e.reply);
  for(const change of [(v:any)=>v.stage="reflector",(v:any)=>v.systemPrompt+="!",(v:any)=>v.body="{}",(v:any)=>v.recorderRequest.binding.observationIds.reverse(),(v:any)=>v.recorderRequest.binding.owner.activeWindow="1",(v:any)=>v.requestBytes++, (v:any)=>v.tools[0].inputSchema.properties.ids.maxItems=1,(v:any)=>v.ownerOrientationBinding.identity.cut=9007199254740993]) {
    const reply=structuredClone(valid);change(reply);const counts={disposed:0};
    assert.deepEqual(await prepareInstalledReflectorCandidate(()=>({reply:JSON.stringify(reply),recorder:holder(()=>({}),counts)}),input()),error("INVALID_REPLY"));assert.equal(counts.disposed,1);
  }
  const counts={disposed:0};
  assert.deepEqual(await prepareInstalledReflectorCandidate(()=>Promise.reject({message:"NATIVE_FAILURE",recorder:holder(()=>({}),counts)}),input()),error("NATIVE_FAILURE"));assert.equal(counts.disposed,1);
  let release!:(v:unknown)=>void;const wait=new Promise(resolve=>{release=resolve;}),late={disposed:0};
  const c=candidate(await prepareInstalledReflectorCandidate(()=>({reply:e.reply,recorder:holder(()=>({}),late,wait)}),input()));
  const pending=c.recorder.preflight(["historical"]);assert.deepEqual(await c.recorder.submit(proposal()),error("BUSY"));c.recorder.abandon();
  release({reply:JSON.stringify({wireVersion:1,status:"ok"}),recorder:holder(()=>({}),late)});
  assert.deepEqual(await pending,error("CLOSED"));assert.equal(late.disposed,1);
  const rejected={disposed:0},owned=holder(()=>({}),rejected);
  owned.preflight=()=>Promise.reject({message:"NATIVE_FAILURE",recorder:holder(()=>({}),rejected)});
  const failed=candidate(await prepareInstalledReflectorCandidate(()=>({reply:e.reply,recorder:owned}),input()));
  assert.deepEqual(await failed.recorder.preflight(["historical"]),error("NATIVE_FAILURE"));
  assert.equal(rejected.disposed,2); // Original accessible holder and rejection continuation.
  const duplicate={disposed:0},bad=holder(()=>({}),duplicate);
  bad.preflight=()=>({reply:'{"wireVersion":1,"status":"ok","status":"ok"}',recorder:holder(()=>({}),duplicate)});
  const malformed=candidate(await prepareInstalledReflectorCandidate(()=>({reply:e.reply,recorder:bad}),input()));
  assert.deepEqual(await malformed.recorder.preflight(["historical"]),error("INVALID_REPLY"));assert.equal(duplicate.disposed,2);
});

test("owner Reflector: malformed owner terminals cannot become legacy references or resolve forged indices",async()=>{
  const e=await raw.prepareInstalledReflectorCandidate(captureInstalledReflector(input()).json);e.recorder.abandon();
  const binding=JSON.parse(e.reply).recorderRequest.binding;
  const valid={wireVersion:3,stage:"installed_reflector",status:"draft",binding,records:[{text:"draft",importance:"high",proposedClassification:nc,observationIndices:["0"]}]};
  for(const change of [(v:any)=>v.wireVersion=1,(v:any)=>v.stage="reflector",(v:any)=>v.binding.pageDigest="d".repeat(64),(v:any)=>v.binding.observationIds.reverse(),(v:any)=>v.records[0].observationIndices=["2"],(v:any)=>v.records[0].observationIndices=["0","0"],(v:any)=>v.records[0].observationIndices=[0],(v:any)=>v.records[0].scope=owner]) {
    const reply=structuredClone(valid);change(reply);const counts={disposed:0};
    const c=candidate(await prepareInstalledReflectorCandidate(()=>({reply:e.reply,recorder:holder(()=>reply,counts)}),input()));
    assert.deepEqual(await c.recorder.finish("clean"),error("INVALID_REPLY"));assert.equal(counts.disposed,1);
  }
});
