import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { createRuntimeStore, projectionRequestDigest } from "./runtime-store.ts";
import type { RuntimeResult, RuntimeScope, MemoryRecord, ObserverInput, SaveProjection, ProjectionHead } from "./runtime-store.ts";
import { coreManifest } from "./projection-store-wire.ts";
import { coreJson } from "./membership-store-wire.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import { DatabaseSync } from "./test-fixtures/sqlite-subprocess.ts";
const addon=fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url)),fixturePath=fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture",import.meta.url));
const binding=loadNativeBinding(addon),store=binding.runtimeStore,raw=createRequire(import.meta.url)(addon) as {runtimeStoreCommand(r:string):Promise<string>};
const error=(code:string)=>({wireVersion:3,status:"error",code});
function ok<T>(r:RuntimeResult<T>):T {assert.equal(r.status,"ok",JSON.stringify(r));if(r.status!=="ok")throw Error();return r.result;}
function nonnull<T>(r:T|null):T {assert.notEqual(r,null);return r!;}
const sha=(v:string)=>createHash("sha256").update(v).digest("hex");
function capture(databasePath:string,scope:RuntimeScope,id:string){const anchor={agentId:scope.agentId,nativeStoreId:scope.nativeStoreId,sessionKey:scope.sessionKey,sessionId:scope.sessionId,nativeGeneration:scope.nativeGeneration,entryId:`entry-${id}`,sequence:null,effectiveParentId:null,messagePosition:null,idempotencyKey:null},messagesJson=`[{"role":"user","content":"PROTECTED SOURCE ${id}","timestamp":9007199254740993}]`;return{databasePath,scope,captureFormat:"delivered-messages-json-v1" as const,messagesJson,target:{advancementId:id,owner:{engineId:"engine",pluginId:null},admission:{anchor,logicalTurnId:id,role:"user" as const},terminal:anchor,deliveredMessagesDigest:{scheme:"delivered-messages-json-v1-sha256" as const,value:sha("om-delivered-messages-json-v1\0"+messagesJson)}}};}
function observed(id:string,input:ObserverInput):MemoryRecord{return{id,text:'PROTECTED BODY 雪 "evidence"',metadata:{sourceTime:input.messages[0].binding.source.timestamp,eventTime:{kind:"unix_millis",value:"-9223372036854775808"},importance:"high",proposedClassification:{kind:"uncertain",catalogId:null,labelIds:[],basis:null,explanation:"pending"},admittedClassification:{kind:"classified",catalogId:"catalog",labelIds:["label"],basis:"mixed",explanation:null},policyRevision:null,explanation:null},derivation:{kind:"observation",sources:[input.messages[0].binding.source]}};}
async function fixture(large=false,empty=false){
 const dir=mkdtempSync(join(tmpdir(),"om-projection-bridge-")),databasePath=join(dir,"memory.sqlite"),locator={hostNamespace:"host",agentId:"agent",nativeStoreId:"native",sessionKey:"key",sessionId:"session"};
 const a=await store.acquire({databasePath,locator,nativeGeneration:"known-generation"});assert.equal(a.status,"ok");if(a.status!=="ok")throw Error();
 const scope=a.scope,scoped={databasePath,scope},captures:{capture:ReturnType<typeof capture>;revision:string}[]=[];
 if(large)new DatabaseSync(databasePath).prepare("UPDATE scopes SET revision=?").run(9007199254740992n);
 async function advance(id:string,empty=false){const c=capture(databasePath,scope,id),r=ok(await store.capture(c));captures.push({capture:c,revision:r.recordedRevision});const input=nonnull(ok(await store.prepareObserver({...scoped,processingStart:"0",maxBytes:8388608}))),records=empty?[]:[observed(`o-${id}`,input)];ok(await store.commitObserver({...scoped,batchId:`observed-${id}`,input,records}));const ri=ok(await store.prepareReflector({...scoped,processingStart:"0",limit:64,maxBytes:2097152}));if(ri)ok(await store.commitReflector({...scoped,batchId:`reflected-${id}`,input:ri,records:empty?[]:[{...records[0],id:`r-${id}`,derivation:{kind:"reflection",observationIds:[records[0].id]}}]}));}
 async function request(selectionId="S1",expectedPredecessor:ProjectionHead|null=null):Promise<SaveProjection>{const state=ok(await store.readProjectionState(scoped)),bodies=[];for(const p of state.snapshot.active)bodies.push(nonnull(ok(await store.readRecordBound({...scoped,header:p.header,upperRevision:state.snapshot.cut,maxBytes:2097152}))));return{selectionId,expectedPredecessor,state,bodies,source:{readerProfile:"synthetic-complete-v1",readerStart:"transcript",selectedTerminalCursor:"  opaque\n游標\t  ",selectedTerminalEntryId:captures.at(-1)!.capture.target.terminal.entryId,selectedPrefixMessageCount:captures.length,expectedOwner:{engineId:"engine",pluginId:null},turns:captures.map((c,i)=>({advancementId:c.capture.target.advancementId,recordedRevision:c.revision,deliveredMessagesDigest:c.capture.target.deliveredMessagesDigest,entries:[{entryId:c.capture.target.terminal.entryId,effectiveParentId:null,visibleOrdinal:large?String(9007199254740989n+BigInt(i)):String(i+1),completeMessageSha256:sha(c.capture.messagesJson.slice(1,-1))}]})),selectedTurnCount:captures.length},policyBinding:"same-session-policy-v1"};}
 await advance("one",empty);return{dir,databasePath,locator,scope,scoped,captures,advance,request,clean(){rmSync(dir,{recursive:true,force:true});}};
}
const native=(databasePath:string,command:unknown)=>raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath,command})).then(JSON.parse);

test("inspection actual addon preserves lossless metadata and selected S1 without protected body hydration or writes", async () => {
 const f = await fixture(true); try {
  const request = await f.request(), saved = ok(await store.saveProjection({ ...f.scoped, request }));
  await f.advance("two");
  const before = ok(await store.readInspection(f.scoped));
  assert.equal(binding.getBindingInfo().apiVersion, 36);
  assert.deepEqual(before.scope, f.scope); assert.equal(Object.keys(before.scope).length, 9);
  assert.ok(BigInt(before.revision) > 9007199254740991n);
  assert.equal(before.selected?.head.selectionId, "S1"); assert.deepEqual(before.selected?.head, saved.head);
  assert.deepEqual(before.selected?.checkpoint, request.state.checkpoint);
  assert.notDeepEqual(before.checkpoint, request.state.checkpoint);
  assert.equal(before.activeObservations, 2); assert.equal(before.activeReflections, 2);
  assert.equal(before.observer.lastRecordCount, 1); assert.equal(before.reflector.lastRecordCount, 1);
  new DatabaseSync(f.databasePath).exec("UPDATE records SET payload='not json'; UPDATE admission_targets SET messages_json='not json'");
  const bytes = readFileSync(f.databasePath);
  assert.deepEqual(ok(await store.readInspection(f.scoped)), before);
  assert.deepEqual(readFileSync(f.databasePath), bytes);
  for (const forbidden of ["PROTECTED BODY", "PROTECTED SOURCE", "messagesJson", "rawJson", "classification", "explanation"]) assert.ok(!JSON.stringify(before).includes(forbidden));
  assert.ok(Buffer.byteLength(JSON.stringify(before)) < 65536);
  assert.equal((await store.resetLocator({ databasePath: f.databasePath, locator: f.locator })).status, "ok");
  const reset = ok(await store.readInspection(f.scoped)); assert.equal(reset.activeObservations, 0); assert.equal(reset.activeReflections, 0);
  assert.equal(reset.selected, null); assert.equal(reset.observer.lastRecordCount, null); assert.equal(reset.capturedRevision, before.capturedRevision);
  ok(await store.retire(f.scoped)); assert.deepEqual(await store.readInspection(f.scoped), error("RETIRED_SCOPE"));
 } finally { f.clean(); }
});

test("inspection real-addon read remains zero-wait under reserved/exclusive writers and never changes database bytes", async () => {
 const f = await fixture();
 try {
  for (const mode of ["reserved", "lock"]) {
   const child = spawn(fixturePath, [mode, f.databasePath], { stdio: ["pipe", "pipe", "pipe"] });
   const closed = new Promise<void>((resolve, reject) => { child.once("close", code => code === 0 ? resolve() : reject(Error("inspection lock fixture failed"))); child.once("error", reject); });
   const lines = createInterface({ input: child.stdout! });
   try {
    await new Promise<void>((resolve, reject) => { lines.on("line", line => { if (line === "LOCKED") resolve(); }); child.once("error", reject); child.once("close", () => reject(Error("fixture closed before ready"))); });
    const before = readFileSync(f.databasePath), reply = await store.readInspection(f.scoped);
    if (mode === "reserved") ok(reply); else assert.deepEqual(reply, error("STORAGE_FAILURE"));
    assert.deepEqual(readFileSync(f.databasePath), before);
   } finally { child.stdin!.end("release\n"); await closed; lines.close(); }
  }
 } finally { f.clean(); }
});

test("inspection strict request/reply validation binds all nine scope fields, integers, bounds and closed metadata", async () => {
 const f = await fixture(); try {
  const reply = await native(f.databasePath, { operation: "read_inspection", scope: f.scope }); ok(reply);
  let calls = 0;
  const strict = createRuntimeStore(() => { calls++; throw Error("not issued"); });
  for (const extra of [{ processingStart: "0" }, { recordId: "forbidden" }, { sessionId: "forbidden" }]) assert.deepEqual(await strict.readInspection({ ...f.scoped, ...extra }), error("INVALID_REQUEST"));
  assert.equal(calls, 0);
  const mutations: ((r: any) => void)[] = [r => { r.result.revision = 9007199254740993; }, r => { r.result.capturedRevision = "01"; },
    r => { r.result.observer.lastRecordCount = null; }, r => { r.result.observer.lastRecordCount = 65; }, r => { r.result.activeObservations = 4097; },
    r => { r.result.text = "protected"; }, r => { r.result.scope = { ...r.result.scope, extra: true }; }, r => { delete r.result.reflectionMaintenance; }];
  for (const key of Object.keys(f.scope)) mutations.push(r => { r.result.scope[key] = "foreign"; });
  for (const mutate of mutations) { const r = structuredClone(reply); mutate(r); assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readInspection(f.scoped), error("INVALID_REPLY"), String(mutate)); }
  new DatabaseSync(f.databasePath).exec("PRAGMA user_version=11"); const before = readFileSync(f.databasePath);
  assert.deepEqual(await store.readInspection(f.scoped), error("UNSUPPORTED_SCHEMA")); assert.deepEqual(readFileSync(f.databasePath), before);
 } finally { f.clean(); }
});

test("actual addon S1 persists across process/P2, matches canonical renderer and byte-level Rust manifest/request commitments",async()=>{
 const f=await fixture(true);try{
  const request=await f.request(),before=ok(await store.readProjectionState(f.scoped)),requestDigest=projectionRequestDigest(request),receipt=ok(await store.saveProjection({...f.scoped,request}));assert.deepEqual({duplicate:receipt.duplicate,stillSelected:receipt.stillSelected},{duplicate:false,stillSelected:true});assert.equal(receipt.head.revision,"1");
  const saved=nonnull(ok(await store.readSelectedProjection(f.scoped)).selected);assert.equal(saved.manifest.requestDigest,requestDigest);assert.deepEqual(saved.head,receipt.head);assert.equal(saved.manifest.source.selectedTerminalCursor,request.source.selectedTerminalCursor);
  const rendered=await binding.renderCurrentMemory({snapshot:request.state.snapshot,bodies:request.bodies});assert.equal(rendered.status,"rendered");if(rendered.status!=="rendered")throw Error();const {selectedIds,rendererVersion,estimatorVersion,textSha256,emittedBytes,estimatedTokens}=rendered.result;assert.deepEqual(saved.manifest.rendering,{selectedIds,rendererVersion,estimatorVersion,orderingVersion:"source-end-creation-v1",textSha256,emittedBytes,estimatedTokens});
  const db=new DatabaseSync(f.databasePath),payload=db.prepare("SELECT manifest FROM projection_manifests WHERE selection_id='S1'").get()?.manifest;assert.equal(typeof payload,"string");assert.equal(payload,coreJson(coreManifest(saved.manifest)));assert.ok(payload.includes('"current":9007199254740993'));assert.ok(payload.includes('"visible_ordinal":9007199254740989'));assert.ok(!JSON.stringify(saved).includes("PROTECTED BODY")&&!JSON.stringify(saved).includes("PROTECTED SOURCE")&&!JSON.stringify(saved).includes("messagesJson"));
  assert.deepEqual(ok(await store.readProjectionState(f.scoped)),before);
  const child=spawnSync(process.execPath,["--input-type=module","-e",`import {loadNativeBinding} from ${JSON.stringify(new URL("./bridge.ts",import.meta.url).href)};const s=loadNativeBinding(process.argv[1]).runtimeStore;process.stdout.write(JSON.stringify(await s.readSelectedProjection(JSON.parse(process.argv[2]))));`,addon,JSON.stringify(f.scoped)],{encoding:"utf8",timeout:10000});assert.equal(child.status,0,child.stderr);assert.deepEqual(ok(JSON.parse(child.stdout)),{processingStart:"0",selected:saved});
  await f.advance("two");assert.notDeepEqual(ok(await store.readProjectionState(f.scoped)),before);assert.deepEqual(ok(await store.readSelectedProjection(f.scoped)),{processingStart:"0",selected:saved});assert.deepEqual(ok(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:requestDigest})),saved);
  assert.deepEqual(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:"0".repeat(64)}),error("PROJECTION_CONFLICT"));assert.equal(ok(await store.readSavedProjection({...f.scoped,selectionId:"absent",expectedRequestDigest:requestDigest})),null);
  new DatabaseSync(f.databasePath).exec("UPDATE records SET payload='not json'; UPDATE admission_targets SET messages_json='not json'");assert.deepEqual(ok(await store.readSelectedProjection(f.scoped)),{processingStart:"0",selected:saved});assert.deepEqual(ok(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:requestDigest})),saved);
 }finally{f.clean();}
});

test("clean-empty projection and shorter whole-prefix selection retain the complete source inventory and reset_window spelling",async()=>{
 const f=await fixture(false,true);try{await f.advance("two",true);const base=await f.request(),request:SaveProjection={...base,source:{...base.source,readerStart:"reset_window",selectedTurnCount:1,selectedPrefixMessageCount:1,selectedTerminalEntryId:base.source.turns[0].entries[0].entryId}};assert.deepEqual(request.bodies,[]);ok(await store.saveProjection({...f.scoped,request}));const saved=nonnull(ok(await store.readSelectedProjection(f.scoped)).selected);assert.equal(saved.manifest.source.turns.length,2);assert.equal(saved.manifest.source.selectedTurnCount,1);assert.equal(saved.manifest.source.readerStart,"reset_window");assert.equal(saved.manifest.requestDigest,projectionRequestDigest(request));assert.deepEqual(saved.manifest.rendering.selectedIds,[]);assert.ok(saved.manifest.rendering.emittedBytes>0);
 }finally{f.clean();}
});

test("actual addon exact duplicate, changed requests, predecessor CAS and old redelivery never repoint",async()=>{
 const f=await fixture();try{const request=await f.request(),one=ok(await store.saveProjection({...f.scoped,request}));assert.deepEqual(ok(await store.saveProjection({...f.scoped,request})),{...one,duplicate:true});
 assert.deepEqual(await store.saveProjection({...f.scoped,request:{...request,policyBinding:"changed"}}),error("PROJECTION_CONFLICT"));assert.deepEqual(await store.saveProjection({...f.scoped,request:{...request,selectionId:"competing"}}),error("PROJECTION_CONFLICT"));
 const twoRequest=await f.request("S2",one.head),two=ok(await store.saveProjection({...f.scoped,request:twoRequest}));assert.equal(two.head.revision,"2");assert.deepEqual(ok(await store.saveProjection({...f.scoped,request})),{...one,duplicate:true,stillSelected:false});assert.deepEqual(ok(await store.readSelectedProjection(f.scoped)).selected?.head,two.head);
 assert.deepEqual(await store.saveProjection({...f.scoped,request:{...twoRequest,selectionId:"S3",expectedPredecessor:{...one.head,digest:"0".repeat(64)}}}),error("PROJECTION_CONFLICT"));
 const selected=nonnull(ok(await store.readSelectedProjection(f.scoped)).selected);assert.equal(new DatabaseSync(f.databasePath).prepare("SELECT manifest FROM projection_manifests WHERE selection_id='S2'").get()?.manifest,coreJson(coreManifest(selected.manifest)));
 }finally{f.clean();}
});

test("actual addon reset retains exact archived selection; retirement refuses reads and writes",async()=>{
 const f=await fixture();try{const request=await f.request();ok(await store.saveProjection({...f.scoped,request}));const saved=ok(await store.readSavedProjection({...f.scoped,selectionId:request.selectionId,expectedRequestDigest:projectionRequestDigest(request)}));assert.equal((await store.resetLocator({databasePath:f.databasePath,locator:f.locator})).status,"ok");assert.deepEqual(ok(await store.readSelectedProjection(f.scoped)),{processingStart:request.state.checkpoint.current,selected:null});assert.deepEqual(ok(await store.readSavedProjection({...f.scoped,selectionId:request.selectionId,expectedRequestDigest:projectionRequestDigest(request)})),saved);assert.equal(ok(await store.saveProjection({...f.scoped,request})).stillSelected,false);
 ok(await store.retire(f.scoped));assert.deepEqual(await store.readSelectedProjection(f.scoped),error("RETIRED_SCOPE"));assert.deepEqual(await store.readSavedProjection({...f.scoped,selectionId:request.selectionId,expectedRequestDigest:projectionRequestDigest(request)}),error("RETIRED_SCOPE"));assert.deepEqual(await store.saveProjection({...f.scoped,request}),error("RETIRED_SCOPE"));for(const table of ["projection_heads","projection_manifests"])assert.equal(new DatabaseSync(f.databasePath).prepare(`SELECT count(*) AS n FROM ${table}`).get()?.n,0);
 }finally{f.clean();}
});

test("facade and independent native entry refuse malformed bounded metadata, scope mismatches and missing nulls before database open",async()=>{
 const f=await fixture();try{const request=await f.request(),mutations:((r:any)=>void)[]=[r=>{delete r.expectedPredecessor;},r=>{delete r.source.expectedOwner.pluginId;},r=>{delete r.source.turns[0].entries[0].effectiveParentId;},r=>{r.extra=true;},r=>{r.selectionId=" ";},r=>{r.state.checkpoint.current="01";},r=>{r.state.snapshot.cut=3;},r=>{r.state.observer.lastResult=null;},r=>{r.state.reflector.cursor.after.ordinal="64";},r=>{r.source.readerStart="reset-window";},r=>{r.source.turns[0].recordedRevision="0";},r=>{r.source.turns[0].entries[0].visibleOrdinal="9007199254740992";},r=>{r.source.turns[0].entries[0].completeMessageSha256="A".repeat(64);},r=>{r.source.selectedTerminalCursor="x".repeat(16385);},r=>{r.source.selectedTerminalEntryId="other";},r=>{r.source.selectedPrefixMessageCount=2;},r=>{r.source.selectedTurnCount=0;},r=>{r.source.turns=[];},r=>{r.source.turns=new Array(65).fill(r.source.turns[0]);},r=>{r.source.turns[0].entries=new Array(129).fill(r.source.turns[0].entries[0]);},r=>{r.bodies=[];},r=>{r.bodies[0].record.text="substituted";},r=>{r.bodies[0].header.payloadDigest="bad";}];
 for(const key of Object.keys(f.scope))for(const boundary of ["state","snapshot","body","active"])mutations.push(r=>{const target=boundary==="state"?r.state.scope:boundary==="snapshot"?r.state.snapshot.scope:boundary==="body"?r.bodies[0].header.scope:r.state.snapshot.active[0].header.scope;target[key]="foreign";});
 const absent=join(f.dir,"not-created","memory.sqlite");let called=0;const strict=createRuntimeStore(()=>{called++;throw Error();});for(const mutate of mutations){const r=structuredClone(request);mutate(r);assert.deepEqual(await strict.saveProjection({...f.scoped,request:r}),error("INVALID_REQUEST"),String(mutate));assert.deepEqual(await native(absent,{operation:"save_projection",scope:f.scope,request:r}),error("INVALID_REQUEST"),String(mutate));}assert.equal(called,0);
 for(const r of [{...request,source:{...request.source,turns:request.source.turns.map(t=>({...t,advancementId:"wrong-capture"}))}},{...request,state:{...request.state,snapshot:{...request.state.snapshot,viewVersion:request.state.snapshot.viewVersion==="0"?request.state.snapshot.cut:"0"}}}])assert.equal((await store.saveProjection({...f.scoped,request:r})).status,"error");
 for(const extra of [{selectionId:"forbidden"},{processingStart:"0"}])assert.deepEqual(await native(absent,{operation:"read_selected_projection",scope:f.scope,...extra}),error("INVALID_REQUEST"));
 assert.deepEqual(await native(absent,{operation:"read_saved_projection",scope:f.scope,selectionId:"S1",expectedRequestDigest:"bad"}),error("INVALID_REQUEST"));
 }finally{f.clean();}
});

test("aggregate encoded request bound refuses the whole input, and native JSON rejects duplicate fields and malformed Unicode",async()=>{
 const f=await fixture();try{const good=await f.request(),r=structuredClone(good) as any;r.bodies=[];r.state.snapshot.active=[];for(let i=0;i<22;i++){const record={...structuredClone(good.bodies[0].record),id:`large-${i}`,text:"\u0001".repeat(65536)},header={...structuredClone(good.bodies[0].header),id:record.id,appendOrdinal:String(i),payloadDigest:`om-record-payload-v1-sha256:${sha("om-record-payload-v1\0"+coreRecordPayload(record))}`};r.bodies.push({header,record});r.state.snapshot.active.push({...structuredClone(good.state.snapshot.active[0]),header});}let called=0;assert.deepEqual(await createRuntimeStore(()=>{called++;throw Error();}).saveProjection({...f.scoped,request:r}),error("INVALID_REQUEST"));assert.equal(called,0);assert.deepEqual(await native(join(f.dir,"absent","never.sqlite"),{operation:"save_projection",scope:f.scope,request:r}),error("TOO_LARGE"));
 const wire=JSON.stringify({wireVersion:3,databasePath:f.databasePath,command:{operation:"save_projection",scope:f.scope,request:good}});for(const duplicate of [wire.replace('"selectionId":"S1"','"selectionId":"S1","selectionId":"S1"'),wire.replace('"expectedPredecessor":null','"expectedPredecessor":null,"expectedPredecessor":null')])assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(duplicate)),error("INVALID_REQUEST"));const bad=structuredClone(good) as any;bad.source.selectedTerminalCursor="\ud800";assert.deepEqual(await native(f.databasePath,{operation:"save_projection",scope:f.scope,request:bad}),error("INVALID_REQUEST"));
 }finally{f.clean();}
});

test("callback-free rejection and full async snapshot include formerly reply-only projectionState input",async()=>{
 const f=await fixture();try{const good=await f.request();let callbacks=0,calls=0;const trap=()=>{callbacks++;throw Error("must not invoke");};const bad:any[]=[new Proxy(good,{getPrototypeOf:trap}),{...good,get state(){return trap();}},{...good,toJSON:trap},{...good,state:new Proxy(good.state,{ownKeys:trap})},{...good,state:{...good.state,get snapshot(){return trap();}}},{...good,state:{...good.state,toJSON:trap}},{...good,bodies:new Array(1)},{...good,source:{...good.source,turns:Object.assign([...good.source.turns],{toJSON:trap})}},Object.assign(Object.create({}),good)];const cycle=structuredClone(good) as any;cycle.state.snapshot=cycle;bad.push(cycle);const strict=createRuntimeStore(()=>{calls++;throw Error();});for(const request of bad){assert.deepEqual(await strict.saveProjection({...f.scoped,request}),error("INVALID_REQUEST"));assert.throws(()=>projectionRequestDigest(request));}assert.equal(calls,0);assert.equal(callbacks,0);
 const request=structuredClone(good),digest=projectionRequestDigest(request),pending=store.saveProjection({...f.scoped,scope:{...f.scope},request});(request.state.scope as any).sessionId="changed";(request.bodies[0].record as any).text="changed";(request.source as any).selectedTerminalCursor="changed";ok(await pending);assert.equal(nonnull(ok(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:digest}))).manifest.requestDigest,digest);
 }finally{f.clean();}
});

test("strict consumers validate captured real replies, exact IDs/digests, saved start and metadata arithmetic without certifying receipt text",async()=>{
 const f=await fixture();try{const request=await f.request(),receipt=await native(f.databasePath,{operation:"save_projection",scope:f.scope,request}),reply=await native(f.databasePath,{operation:"read_selected_projection",scope:f.scope});ok(receipt);ok(reply);const invalid=error("INVALID_REPLY");
 for(const mutate of [(r:any)=>{r.result.processingStart="1";},(r:any)=>{r.result.selected.head.digest="0".repeat(64);},(r:any)=>{r.result.selected.head.revision="2";},(r:any)=>{r.result.selected.manifest.requestDigest="not-digest";},(r:any)=>{r.result.selected.manifest.predecessor={selectionId:"old",digest:"a".repeat(64),revision:"1"};},(r:any)=>{r.result.selected.manifest.rendering.selectedIds.reverse();},(r:any)=>{r.result.selected.manifest.rendering.orderingVersion="wrong";},(r:any)=>{r.result.selected.manifest.rendering.estimatedTokens++;},(r:any)=>{r.result.selected.manifest.source.turns[0].entries[0].visibleOrdinal="0";},(r:any)=>{delete r.result.selected.manifest.source.expectedOwner.pluginId;},(r:any)=>{r.result.selected.manifest.text="forbidden";},(r:any)=>{r.result.selected.manifest.state.snapshot.scope.lineageId="foreign";}]){const r=structuredClone(reply);mutate(r);assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(r)).readSelectedProjection(f.scoped),invalid,String(mutate));}
 const saved=reply.result.selected;for(const [selectionId,expectedRequestDigest] of [["wrong",saved.manifest.requestDigest],["S1","0".repeat(64)]])assert.deepEqual(await createRuntimeStore(()=>JSON.stringify({...reply,operation:"read_saved_projection",result:saved})).readSavedProjection({...f.scoped,selectionId,expectedRequestDigest}),invalid);
 for(const mutate of [(r:any)=>{r.result.head.selectionId="wrong";},(r:any)=>{r.result.head.revision="2";},(r:any)=>{r.result.duplicate=false;r.result.stillSelected=false;},(r:any)=>{r.result.duplicate="yes";}]){const r=structuredClone(receipt);mutate(r);assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(r)).saveProjection({...f.scoped,request}),invalid);}
 // Receipts cannot establish rendered bytes. A well-formed alternate head digest
 // remains only an opaque save receipt, not a reconstructed manifest assertion.
 const opaque=structuredClone(receipt);opaque.result.head.digest="b".repeat(64);assert.equal((await createRuntimeStore(()=>JSON.stringify(opaque)).saveProjection({...f.scoped,request})).status,"ok");
 }finally{f.clean();}
});

test("reserved writer permits metadata reads; save fails without wait; schema11 refuses all operations without mutation",async()=>{
 const f=await fixture();let child:ReturnType<typeof spawn>|undefined,closed:Promise<void>|undefined,lines:ReturnType<typeof createInterface>|undefined;
 try{const request=await f.request();ok(await store.saveProjection({...f.scoped,request}));const next=await f.request("S2",nonnull(ok(await store.readSelectedProjection(f.scoped)).selected).head),digest=projectionRequestDigest(request);
 child=spawn(fixturePath,["reserved",f.databasePath],{stdio:["pipe","pipe","pipe"]});closed=new Promise((resolve,reject)=>{child!.once("close",code=>code===0?resolve():reject(Error("fixture failed")));child!.once("error",reject);});lines=createInterface({input:child.stdout!});await new Promise<void>((resolve,reject)=>{lines!.on("line",s=>{if(s==="LOCKED")resolve();});child!.once("error",reject);child!.once("close",()=>reject(Error("closed early")));});
 const bytes=readFileSync(f.databasePath);ok(await store.readSelectedProjection(f.scoped));nonnull(ok(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:digest})));assert.deepEqual(await store.saveProjection({...f.scoped,request:next}),error("STORAGE_FAILURE"));assert.deepEqual(readFileSync(f.databasePath),bytes);child.stdin!.end("release\n");await closed;lines.close();child=undefined;
 new DatabaseSync(f.databasePath).exec("PRAGMA user_version=11");const old=readFileSync(f.databasePath);assert.deepEqual(await store.readSelectedProjection(f.scoped),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(await store.readSavedProjection({...f.scoped,selectionId:"S1",expectedRequestDigest:digest}),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(await store.saveProjection({...f.scoped,request:next}),error("UNSUPPORTED_SCHEMA"));assert.deepEqual(readFileSync(f.databasePath),old);
 }finally{child?.stdin?.end("release\n");await closed;lines?.close();f.clean();}
});
