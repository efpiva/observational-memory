import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { parseOmConfig } from "../config.ts";
import { actualStore, addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { config, syntheticAuth } from "./embedding-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccess } from "./session-access.ts";
import { createSessionOwnerIndex } from "./session-owner-index.ts";
import type { OwnerIndexPageRequest } from "./session-owner-index.ts";
import type { EmbeddingDependencies } from "./embeddings.ts";
import { INDEX_BYTES } from "./indexing.ts";

const native = loadNativeBinding(addonPath), pageRequest = { after: null, upperRevision: null };
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status,"ok",JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
function available<T extends { status: string }>(r: T): Extract<T,{ status: "ok" }> { assert.equal(r.status,"ok",JSON.stringify(r)); return r as Extract<T,{status:"ok"}>; }
function record(id: string, derivation: MemoryRecord["derivation"], restricted = false): MemoryRecord {
  const classification = restricted ? { kind:"uncertain" as const,catalogId:null,labelIds:[],basis:null,explanation:"synthetic restriction" } : {kind:"not_configured" as const};
  return { id,text:`Synthetic ${id} é`,derivation,metadata:{sourceTime:{kind:"unknown"},eventTime:{kind:"unknown"},importance:"high",proposedClassification:classification,admittedClassification:classification,policyRevision:null,explanation:null} };
}
async function fixture(count = 2, restricted = false, remove = false) {
  const f = await captureFixture({enabled:true,lookbackDays:null}), store = actualStore(), bindings: SessionAccess[] = [];
  const indexes: Awaited<ReturnType<typeof createSessionOwnerIndex>>[] = [];
  const turn = f.turn(); Object.assign(turn.admission,{rawSeq:1,activeMessagePosition:1,effectiveParentId:"history"}); Object.assign(turn.terminal,{rawSeq:2,activeMessagePosition:2});
  const consumer = f.consumer(); assert.equal((await consumer.commitTurn(turn)).status,"committed"); await consumer.dispose();
  const events = [{type:"message",id:"history",parentId:null,message:{role:"user",content:"synthetic retained history"}},
    {type:"message",id:"user-entry",parentId:"history",message:turn.messages[0]}, {type:"message",id:"terminal",parentId:"user-entry",message:turn.messages[1]}];
  async function attachment(runtime = store) {
    const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const a = await createSessionAccess({agentId:"main",sessionKey:"agent:main:main",sessionId:"old"}, {
      host:f.host,config:parsed.config,environment:target,loadSdk:async()=>f.sdk,loadStore:async()=>runtime,
      loadHistoryIntakeModule:async()=>({loadTranscriptEvents:async()=>events}),loadHistoricalObserverPreparation:async()=>native });
    if (a.status !== "attached") assert.fail(); bindings.push(a.binding);
    const access = a.binding, scope = (await access.discoverScopes())[0]; return {access,scope,config:parsed.config};
  }
  const seed = await attachment(), scoped = {databasePath:seed.access.identity.databasePath,scope:seed.scope};
  const expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = {...scoped,expected};
  await seed.access.intakeHistory!(seed.scope);
  const history = await seed.access.prepareHistoricalObserver!(seed.scope); if (history.kind !== "whole") assert.fail(JSON.stringify(history));
  ok(await store.commitInstalledHistoricalObserver({...owned,scope:history.input.descriptor.scope,batchId:"history-seed",input:history.input,dispositions:history.dispositions,
    records:[record("historical",{kind:"observation",sources:[history.input.entries[0].source]})]}));
  const reflector = ok(await store.prepareOwnerReflector({...owned,limit:64,maxBytes:INDEX_BYTES}));
  ok(await store.commitOwnerReflector({...scoped,batchId:"reflector-seed",input:reflector,records:[record("reflection",{kind:"reflection",observationIds:["historical"]})]}));
  const live = ok(await store.prepareInstalledObserver({...owned,maxBytes:INDEX_BYTES})); if (live.status !== "ready") assert.fail(JSON.stringify(live));
  ok(await store.commitInstalledObserver({...owned,batchId:"live-seed",input:live.input,
    records:Array.from({length:count},(_,i)=>record(`accepted-${i}`,{kind:"observation",sources:[live.input.messages[0].binding.source]},restricted && i===0))}));
  if (remove) {
    const examined = ok(await store.prepareOwnerReflector({...owned,limit:64,maxBytes:INDEX_BYTES}));
    ok(await store.commitOwnerReflector({...scoped,batchId:"live-examination",input:examined,records:[]}));
    const snapshot = ok(await store.readOwnerActiveMemorySnapshot({...scoped,owner:expected.owner,window:expected.activeWindow,upperRevision:null}));
    const bodies = await Promise.all(snapshot.active.map(async p=>ok(await store.readOwnerRecordBound({...scoped,header:p.header,upperRevision:snapshot.cut,maxBytes:INDEX_BYTES}))!));
    const removed = snapshot.active.find(p=>p.header.id==="accepted-0")!;
    const attempt = ok(await store.beginOwnerMaintenance({...scoped,snapshot,kind:"observation",attemptId:"inactive-seed",identity:{pressure:"1",target:"1",renderer:"om-owner-memory-jsonl-v1",estimator:"utf8-ceil-div4-v1",policy:"synthetic",operatorRetry:null}}));
    const proposal = {attempt,snapshot,batchId:"inactive-seed",fullyRead:[{record:removed,state:"active" as const,event:null}],additions:[],changes:[{recordId:removed.header.id,action:{action:"remove" as const,reason:"low_value" as const,rationale:"synthetic setup",replacements:[]}}]};
    const comparison = await native.compareOwnerMaintenance({snapshot,bodies,proposal,supportBodies:[bodies.find(b=>b.header.id===removed.header.id)!],targetTokens:"1"});
    if (comparison.status !== "owner_compared") assert.fail(JSON.stringify(comparison));
    ok(await store.publishOwnerMaintenance({...scoped,proposal,expectedComparedDigest:comparison.result.proposalDigest}));
  }
  await seed.access.dispose();
  f.cfg.plugins.entries["observational-memory"].config.embeddings = config("http://127.0.0.1:1/v1/");
  let auth = 0; const requests: {url:string;body:string}[] = [];
  f.api.runtime.agent.resolveAgentWorkspaceDir = function(cfg:unknown,agentId:string) { assert.equal(this,f.api.runtime.agent); assert.equal(cfg,f.cfg); assert.equal(agentId,"main"); return f.root; };
  f.api.runtime.modelAuth.resolveApiKeyForProvider = async function(args:any) { assert.equal(this,f.api.runtime.modelAuth); assert.equal(args.cfg,f.cfg); assert.equal(args.provider,"synthetic"); auth++; return syntheticAuth; };
  const dependencies: EmbeddingDependencies = {loadMarkerPredicate:async()=>()=>false,fetch:async(url,init)=>{
    const body = String(init!.body); requests.push({url:String(url),body});
    const b = JSON.parse(body); return new Response(JSON.stringify({model:b.model,data:b.input.map((_:unknown,index:number)=>({index,embedding:[1,0]})).reverse()}));
  }};
  async function attach(runtime = store, deps = dependencies) {
    const a = await attachment(runtime), cfg = JSON.stringify(f.cfg), {access,scope} = a;
    const index = await createSessionOwnerIndex({scope,identity:access.identity,store:runtime,revision:"synthetic",config:a.config,host:f.host,signal:access.signal,
      live() { if (access.signal.aborted || JSON.stringify(f.cfg)!==cfg) throw Error("synthetic stale attachment"); },
      async current() { await access.verifyInstalledExtraction!(scope); const {stateRoot,agentId,nativeStoreId} = access.identity; return {storePath:f.legacyStore,placement:{stateRoot,agentId,nativeStoreId}}; },
      subscribe(invalidate) { access.signal.addEventListener("abort",invalidate); return ()=>access.signal.removeEventListener("abort",invalidate); },
      supervise:operation=>operation(),embeddingDependencies:deps });
    indexes.push(index); return {...a,index};
  }
  async function range() { return ok(await store.readOwnerRecordHeaders({...owned,...pageRequest,limit:64,maxBytes:INDEX_BYTES})); }
  async function progress() { return {checkpoint:ok(await store.readCheckpoint(scoped)),observer:ok(await store.readInstalledObserverProgress(owned)),reflector:ok(await store.readOwnerReflectorProgress(owned))}; }
  return {f,store,scoped,owned,expected,attach,range,progress,requests,dependencies,auth:()=>auth,
    async close() { for (const index of indexes) await index.dispose(); for (const b of bindings) await b.dispose(); await f.clean(); }};
}
function watch(f: Awaited<ReturnType<typeof fixture>>) {
  const counts = {headers:0,metadata:0,bodies:0,put:0,rank:0}, cuts:string[]=[];
  const forbidden = async()=>assert.fail("owner index must not use legacy vectors or source hydration");
  const store: RuntimeStore = {...f.store,readRecordHeaders:forbidden,readVectorMetadata:forbidden,putVectors:forbidden,rankVectors:forbidden,
    read:forbidden,readSourceBound:forbidden,readHistoricalEntriesBound:forbidden,readOwnerActiveMemorySnapshot:forbidden,
    async readOwnerRecordHeaders(r) {counts.headers++;return f.store.readOwnerRecordHeaders(r);},
    async readOwnerVectorMetadata(r) {counts.metadata++;assert.equal(typeof r.upperRevision,"string");cuts.push(r.upperRevision);return f.store.readOwnerVectorMetadata(r);},
    async readOwnerRecordBound(r) {counts.bodies++;return f.store.readOwnerRecordBound(r);},
    async putOwnerVectors(r) {counts.put++;return f.store.putOwnerVectors(r);},
    async rankOwnerVectors(r) {counts.rank++;assert.equal(typeof r.upperRevision,"string");return f.store.rankOwnerVectors(r);},
  }; return {store,counts,cuts};
}

test("owner index: mixed history/live and inactive records index, reopen and rank at one honest cut; existing vectors use a later explicit metadata cut",async()=>{
  const f = await fixture(20,false,true);
  try {
    const w=watch(f), a=await f.attach(w.store), before=await f.progress(), old=await f.range();
    let request:OwnerIndexPageRequest=pageRequest, indexed=0; const sizes:number[]=[];
    do {const r=available(await a.index.indexPage(request));indexed+=r.inserted;sizes.push(r.examined);if(!r.hasMore)break;request={after:r.after,upperRevision:r.upperRevision};} while(true);
    assert.deepEqual(sizes,[16,6]);assert.equal(indexed,22);assert.equal(w.counts.bodies,22);assert.equal(w.counts.put,2);
    const docs=f.requests.flatMap(r=>JSON.parse(r.body).input);assert.equal(docs.length,22);assert.ok(docs.includes("Synthetic historical é"));assert.ok(docs.includes("Synthetic accepted-0 é"));
    const post=await f.range(), oldSearch=available(await a.index.searchHeaders({text:"query",limit:32,maxRecords:4096,upperRevision:old.upperRevision}));
    assert.equal(oldSearch.availability,"partial");assert.equal(oldSearch.missing,22);assert.deepEqual(oldSearch.hits,[]);
    await a.index.dispose(); await a.access.dispose();
    const next=await f.attach(w.store), calls=f.requests.length, auth=f.auth();
    const repeated=available(await next.index.indexPage({after:null,upperRevision:old.upperRevision}));
    assert.equal(repeated.present,16);assert.equal(repeated.inserted,0);assert.equal(f.requests.length,calls);assert.equal(f.auth(),auth);
    assert.ok(BigInt(w.cuts.at(-1)!)>BigInt(old.upperRevision));
    const ranked=available(await next.index.searchHeaders({text:"query",limit:32,maxRecords:4096,upperRevision:post.upperRevision}));
    assert.equal(ranked.availability,"complete");assert.equal(ranked.hits.length,22);assert.equal(ranked.upperRevision,post.upperRevision);
    const inactive=ranked.hits.find(h=>h.header.id==="accepted-0")!;assert.ok(inactive);
    assert.equal(ok(await f.store.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:f.expected.activeWindow,cut:post.upperRevision,headers:[inactive.header]}))[0].state,"removed");
    assert.deepEqual(new Set(ranked.hits.flatMap(h=>h.header.lineage.filter(e=>e.kind==="terminal").map(e=>e.reference.origin.kind))),new Set(["historical_event","accepted"]));
    const limited=available(await next.index.searchHeaders({text:"query",limit:1,maxRecords:1,upperRevision:post.upperRevision}));assert.deepEqual(limited.partialReasons,["scan_limit"]);
    assert.deepEqual(await f.progress(),before);assert.ok(w.counts.metadata>=3);assert.ok(w.counts.rank>=3);
  } finally {await f.close();}
});

test("owner index: missing and changed profiles are partial, disabled and invalid requests do not send or write",async()=>{
  const f=await fixture();
  try {
    const w=watch(f), a=await f.attach(w.store), cut=(await f.range()).upperRevision, before=await f.progress();
    const missing=available(await a.index.searchHeaders({text:"query",limit:2,maxRecords:4096,upperRevision:cut}));assert.equal(missing.missing,4);assert.deepEqual(missing.partialReasons,["missing_vectors"]);
    available(await a.index.indexPage(pageRequest));await a.index.dispose();await a.access.dispose();
    f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion="changed";
    const b=await f.attach(w.store), changed=available(await b.index.searchHeaders({text:"query",limit:2,maxRecords:4096,upperRevision:(await f.range()).upperRevision}));assert.equal(changed.missing,4);assert.equal(changed.availability,"partial");
    const calls=f.requests.length, puts=w.counts.put, header=(await f.range()).headers[0];
    assert.deepEqual(await b.index.indexPage({after:{...header,owner:{...header.owner,sessionId:"foreign"}},upperRevision:cut}),{status:"unavailable",code:"invalid_input"});
    assert.deepEqual(await b.index.searchHeaders({text:"query",limit:1,maxRecords:1} as any),{status:"unavailable",code:"invalid_input"});
    await b.index.dispose();await b.access.dispose();delete f.f.cfg.plugins.entries["observational-memory"].config.embeddings;
    const disabled=await f.attach(w.store);assert.deepEqual(await disabled.index.indexPage(pageRequest),{status:"unavailable",code:"disabled"});
    assert.deepEqual(await disabled.index.searchHeaders({text:"query",limit:1,maxRecords:1,upperRevision:cut}),{status:"unavailable",code:"disabled"});
    assert.equal(f.requests.length,calls);assert.equal(w.counts.put,puts);assert.deepEqual(await f.progress(),before);
  } finally {await f.close();}
});

test("owner index: restricted headers, mismatched metadata and unavailable auth never write or send document text",async()=>{
  for(const mode of ["restricted","metadata","auth","identity"] as const){
    const f=await fixture(2,mode==="restricted");
    try {
      const w=watch(f), runtime:RuntimeStore={...w.store,async readOwnerVectorMetadata(r){const reply=await w.store.readOwnerVectorMetadata(r);return mode==="metadata"&&reply.status==="ok"?{...reply,result:{...reply.result,entries:[...reply.result.entries].reverse()}}:reply;}};
      if(mode==="auth")f.f.api.runtime.modelAuth.resolveApiKeyForProvider=async()=>({mode:"oauth",apiKey:"not-used"});
      const a=await f.attach(runtime), before=await readFile(f.scoped.databasePath);
      if(mode==="identity")f.f.setSession("replacement");
      const result=await a.index.indexPage(pageRequest);
      assert.notEqual(result.status,"ok");assert.equal(w.counts.put,0);assert.equal(f.requests.length,0);assert.deepEqual(await readFile(f.scoped.databasePath),before);
      if(mode!=="auth")assert.equal(w.counts.bodies,0);
    } finally {await f.close();}
  }
});

test("owner index: closure joins an issued write, withholds success as unconfirmed and never retries",async()=>{
  const f=await fixture(),entered=gate(),release=gate();
  try {
    const w=watch(f), a=await f.attach({...w.store,async putOwnerVectors(r){const result=await w.store.putOwnerVectors(r);entered.release();await release.promise;return result;}}), before=await f.progress();
    const pending=a.index.indexPage(pageRequest);await entered.promise;
    let joined=false;const disposing=a.index.dispose().then(()=>{joined=true;});await Promise.resolve();assert.equal(joined,false);
    release.release();assert.deepEqual(await pending,{status:"unavailable",code:"commit_unconfirmed"});await disposing;assert.equal(w.counts.put,1);
    const next=await f.attach(w.store), calls=f.requests.length, repeated=available(await next.index.indexPage(pageRequest));assert.equal(repeated.present,4);assert.equal(f.requests.length,calls);assert.deepEqual(await f.progress(),before);
  } finally {release.release();await f.close();}
});

test("owner index: disposal joins outstanding synthetic auth even after cancellation returns, without HTTP or writes",async()=>{
  const f=await fixture(),entered=gate(),release=gate();
  try {
    const w=watch(f), a=await f.attach(w.store), before=await f.progress();
    f.f.api.runtime.modelAuth.resolveApiKeyForProvider=async()=>{entered.release();await release.promise;return syntheticAuth;};
    const pending=a.index.indexPage(pageRequest);await entered.promise;
    let joined=false;const disposing=a.index.dispose().then(()=>{joined=true;});
    assert.deepEqual(await pending,{status:"unavailable",code:"cancelled"});assert.equal(joined,false);
    release.release();await disposing;assert.equal(w.counts.put,0);assert.equal(f.requests.length,0);assert.deepEqual(await f.progress(),before);
  } finally {release.release();await f.close();}
});

test("owner index: configuration or cancellation after synthetic HTTP prevents writes and ranking",async()=>{
  for(const operation of ["index","search"] as const)for(const stop of ["config","cancel"] as const){
    const f=await fixture(),controller=new AbortController();
    try {
      const w=watch(f), a=await f.attach(w.store,{...f.dependencies,async fetch(url,init){const result=await f.dependencies.fetch!(url,init);if(stop==="config")f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion="stale";else controller.abort();return result;}}), before=await f.progress();
      const cut=(await f.range()).upperRevision;
      const result=operation==="index"?await a.index.indexPage({...pageRequest,signal:controller.signal})
        :await a.index.searchHeaders({text:"query",limit:2,maxRecords:32,upperRevision:cut,signal:controller.signal});assert.notEqual(result.status,"ok");assert.equal(w.counts.put,0);assert.equal(w.counts.rank,0);assert.deepEqual(await f.progress(),before);
    } finally {await f.close();}
  }
});
