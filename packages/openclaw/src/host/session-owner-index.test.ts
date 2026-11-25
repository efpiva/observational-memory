import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { DatabaseSync } from "../../../core/src/test-fixtures/sqlite-subprocess.ts";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { parseOmConfig } from "../config.ts";
import { actualStore, addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { config, syntheticAuth } from "./embedding-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccessOptions, SessionAccess } from "./session-access.ts";
import { createSessionOwnerIndex } from "./session-owner-index.ts";
import type { OwnerIndexPageRequest } from "./session-owner-index.ts";
import type { EmbeddingDependencies } from "./embeddings.ts";
import { INDEX_BYTES } from "./indexing.ts";
import { prepareSessionOwnerMaintenance } from "./session-owner-maintenance.ts";
import { createInstalledMaintenanceSearch } from "../installed-maintenance-search-tool.ts";
import { canonical, inputHash } from "../worker-input.ts";
import { checkedSearchResult } from "../installed-maintenance-search-evidence.ts";
import { maintenanceDisclosureRequest } from "../policy/installed-maintenance-binding.ts";
import { deliveryCommitment, deliveryHash } from "../policy/maintenance-tool-delivery-binding.ts";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { standalonePolicyFactory } from "../policy/standalone.ts";
import { responsesToolId } from "../responses-content.ts";
import type { InstalledMaintenanceToolDeliveryRequest, PolicyHost } from "@efpiva/observational-memory/policy/types";
import { createNativeStageWorkers, prepareSessionInstalledMaintenance, runSessionInstalledMaintenancePublication } from "../workers.ts";
import { driveMaintenance } from "../maintenance-worker-test-fixture.ts";
import type { Context } from "../maintenance-worker-test-fixture.ts";

const native = loadNativeBinding(addonPath), pageRequest = { after: null, upperRevision: null };
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status,"ok",JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
function available<T extends { status: string }>(r: T): Extract<T,{ status: "ok" }> { assert.equal(r.status,"ok",JSON.stringify(r)); return r as Extract<T,{status:"ok"}>; }
function record(id: string, derivation: MemoryRecord["derivation"], restricted = false): MemoryRecord {
  const classification = restricted ? { kind:"uncertain" as const,catalogId:null,labelIds:[],basis:null,explanation:"synthetic restriction" } : {kind:"not_configured" as const};
  return { id,text:`Synthetic ${id} é`,derivation,metadata:{sourceTime:{kind:"unknown"},eventTime:{kind:"unknown"},importance:"high",proposedClassification:classification,admittedClassification:classification,policyRevision:null,explanation:null} };
}
async function fixture(count = 2, restricted = false, remove = false, texts: Record<string,string> = {}, removedId = "accepted-0") {
  const seedRecord = (id: string, derivation: MemoryRecord["derivation"], label = false) => {
    const value = record(id, derivation, label); return { ...value, text: texts[id] ?? value.text };
  };
  const f = await captureFixture({enabled:true,lookbackDays:null}), store = actualStore(), bindings: SessionAccess[] = [];
  const indexes: Awaited<ReturnType<typeof createSessionOwnerIndex>>[] = [];
  const turn = f.turn(); Object.assign(turn.admission,{rawSeq:1,activeMessagePosition:1,effectiveParentId:"history"}); Object.assign(turn.terminal,{rawSeq:2,activeMessagePosition:2});
  const consumer = f.consumer(); assert.equal((await consumer.commitTurn(turn)).status,"committed"); await consumer.dispose();
  const events = [{type:"message",id:"history",parentId:null,message:{role:"user",content:"synthetic retained history"}},
    {type:"message",id:"user-entry",parentId:"history",message:turn.messages[0]}, {type:"message",id:"terminal",parentId:"user-entry",message:turn.messages[1]}];
  async function attachment(runtime = store, overrides: Partial<SessionAccessOptions> = {}) {
    const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const a = await createSessionAccess({agentId:"main",sessionKey:"agent:main:main",sessionId:"old"}, {
      host:f.host,config:parsed.config,environment:target,loadSdk:async()=>f.sdk,loadStore:async()=>runtime,
      loadHistoryIntakeModule:async()=>({loadTranscriptEvents:async()=>events}),loadHistoricalObserverPreparation:async()=>native,...overrides });
    if (a.status !== "attached") assert.fail(); bindings.push(a.binding);
    const access = a.binding, scope = (await access.discoverScopes())[0]; return {access,scope,config:parsed.config};
  }
  const seed = await attachment(), scoped = {databasePath:seed.access.identity.databasePath,scope:seed.scope};
  const expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = {...scoped,expected};
  await seed.access.intakeHistory!(seed.scope);
  const history = await seed.access.prepareHistoricalObserver!(seed.scope); if (history.kind !== "whole") assert.fail(JSON.stringify(history));
  ok(await store.commitInstalledHistoricalObserver({...owned,scope:history.input.descriptor.scope,batchId:"history-seed",input:history.input,dispositions:history.dispositions,
    records:[seedRecord("historical",{kind:"observation",sources:[history.input.entries[0].source]})]}));
  const reflector = ok(await store.prepareOwnerReflector({...owned,limit:64,maxBytes:INDEX_BYTES}));
  ok(await store.commitOwnerReflector({...scoped,batchId:"reflector-seed",input:reflector,records:[seedRecord("reflection",{kind:"reflection",observationIds:["historical"]})]}));
  const live = ok(await store.prepareInstalledObserver({...owned,maxBytes:INDEX_BYTES})); if (live.status !== "ready") assert.fail(JSON.stringify(live));
  ok(await store.commitInstalledObserver({...owned,batchId:"live-seed",input:live.input,
    records:Array.from({length:count},(_,i)=>seedRecord(`accepted-${i}`,{kind:"observation",sources:[live.input.messages[0].binding.source]},restricted && i===0))}));
  if (remove) {
    const examined = ok(await store.prepareOwnerReflector({...owned,limit:64,maxBytes:INDEX_BYTES}));
    ok(await store.commitOwnerReflector({...scoped,batchId:"live-examination",input:examined,records:[]}));
    const snapshot = ok(await store.readOwnerActiveMemorySnapshot({...scoped,owner:expected.owner,window:expected.activeWindow,upperRevision:null}));
    const bodies = await Promise.all(snapshot.active.map(async p=>ok(await store.readOwnerRecordBound({...scoped,header:p.header,upperRevision:snapshot.cut,maxBytes:INDEX_BYTES}))!));
    const removed = snapshot.active.find(p=>p.header.id===removedId)!;
    const attempt = ok(await store.beginOwnerMaintenance({...scoped,snapshot,kind:removed.header.kind,attemptId:"inactive-seed",identity:{pressure:"1",target:"1",renderer:"om-owner-memory-jsonl-v1",estimator:"utf8-ceil-div4-v1",policy:"synthetic",operatorRetry:null}}));
    const proposal = {attempt,snapshot,batchId:"inactive-seed",fullyRead:[{record:removed,state:"active" as const,event:null}],additions:[],changes:[{recordId:removed.header.id,action:{action:"remove" as const,reason:"low_value" as const,rationale:"synthetic setup",replacements:[]}}]};
    const comparison = await native.compareOwnerMaintenance({snapshot,bodies,proposal,supportBodies:[bodies.find(b=>b.header.id===removed.header.id)!],targetTokens:"1"});
    if (comparison.status !== "owner_compared") assert.fail(JSON.stringify(comparison));
    ok(await store.publishOwnerMaintenance({...scoped,proposal,expectedComparedDigest:comparison.result.proposalDigest}));
  }
  await seed.access.dispose();
  f.cfg.plugins.entries["observational-memory"].config.embeddings = config("http://127.0.0.1:1/v1/");
  f.cfg.plugins.entries["observational-memory"].config.memory = {pressureTokens:1,targetTokens:1};
  let auth = 0; const requests: {url:string;body:string}[] = [];
  f.api.runtime.agent.resolveAgentWorkspaceDir = function(cfg:unknown,agentId:string) { assert.equal(this,f.api.runtime.agent); assert.equal(cfg,f.cfg); assert.equal(agentId,"main"); return f.root; };
  f.api.runtime.modelAuth.resolveApiKeyForProvider = async function(args:any) { assert.equal(this,f.api.runtime.modelAuth); assert.equal(args.cfg,f.cfg); assert.equal(args.provider,"synthetic"); auth++; return syntheticAuth; };
  const dependencies: EmbeddingDependencies = {loadMarkerPredicate:async()=>()=>false,fetch:async(url,init)=>{
    const body = String(init!.body); requests.push({url:String(url),body});
    const b = JSON.parse(body); return new Response(JSON.stringify({model:b.model,data:b.input.map((_:unknown,index:number)=>({index,embedding:[1,0]})).reverse()}));
  }};
  async function attach(runtime = store, deps = dependencies, overrides: Partial<SessionAccessOptions> = {}) {
    const a = await attachment(runtime, {embeddingDependencies:deps,...overrides}), cfg = JSON.stringify(f.cfg), {access,scope} = a;
    const input: Parameters<typeof createSessionOwnerIndex>[0] = {scope,identity:access.identity,store:runtime,revision:"synthetic",config:a.config,host:f.host,signal:access.signal,
      live() { if (access.signal.aborted || JSON.stringify(f.cfg)!==cfg) throw Error("synthetic stale attachment"); },
      async current() { await access.verifyInstalledExtraction!(scope); const {stateRoot,agentId,nativeStoreId} = access.identity; return {storePath:f.legacyStore,placement:{stateRoot,agentId,nativeStoreId}}; },
      subscribe(invalidate) { access.signal.addEventListener("abort",invalidate); return ()=>access.signal.removeEventListener("abort",invalidate); },
      supervise:operation=>operation(),embeddingDependencies:deps };
    const index = await createSessionOwnerIndex(input);
    indexes.push(index); return {...a,index,input};
  }
  async function range() { return ok(await store.readOwnerRecordHeaders({...owned,...pageRequest,limit:64,maxBytes:INDEX_BYTES})); }
  async function progress() { return {checkpoint:ok(await store.readCheckpoint(scoped)),observer:ok(await store.readInstalledObserverProgress(owned)),reflector:ok(await store.readOwnerReflectorProgress(owned))}; }
  return {f,store,scoped,owned,expected,attach,range,progress,requests,dependencies,auth:()=>auth,
    async close() { for (const index of indexes) await index.dispose(); for (const b of bindings) await b.dispose(); await f.clean(); }};
}
async function prepared(a: { input: Parameters<typeof createSessionOwnerIndex>[0] }, recordKind: "observation" | "reflection" = "observation") {
  const result = await prepareSessionOwnerMaintenance({ ...a.input, recordKind, loadRendering: async()=>native, loadCandidate: async()=>native });
  if(result.status!=="prepared")assert.fail(JSON.stringify(result)); return result;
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

async function installedWorker(kind:"observation"|"reflection",scenario:(c:Context)=>Promise<unknown>,wrap:(store:RuntimeStore)=>RuntimeStore=store=>store,embeddings=true,publication?:Partial<SessionAccessOptions>){
  const targetId=kind==="observation"?"historical":"reflection", f=await fixture(2,false,!publication,{},targetId);
  if (publication) {
    const input = ok(await f.store.prepareOwnerReflector({ ...f.owned, limit: 64, maxBytes: INDEX_BYTES }));
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "publication-examined", input, records: [] }));
  }
  f.f.cfg.plugins.entries["observational-memory"].hooks={allowConversationAccess:true};
  if(!embeddings)delete f.f.cfg.plugins.entries["observational-memory"].config.embeddings;
  const parsed=parseOmConfig(f.f.cfg.plugins.entries["observational-memory"].config);if(parsed.status!=="enabled")assert.fail();
  const route={provider:"synthetic",model:"synthetic"};let calls=0;
  const runner=createNativeStageWorkers({config:parsed.config,binding:native,signal:f.f.host.signal,environment:target,
    host:{profileApi:f.f.api,currentConfig:()=>f.f.cfg,resolveAgentWorkspaceDir:()=>f.f.root,resolveDefaultModelForAgent:()=>route,
      async runEmbeddedAgent(p){calls++;return driveMaintenance(p,runner,scenario,route);}}});
  const a=await f.attach(wrap(f.store),f.dependencies,{installedMaintenanceWorkers:runner,loadOwnerMemoryRendering:async()=>native,loadInstalledMaintenanceCandidate:async()=>native,loadOwnerMaintenanceComparison:async()=>native,...publication});
  if(embeddings)available(await a.index.indexPage(pageRequest));
  return {f,a,runner,targetId,calls:()=>calls,
    async ticket(){const r=await a.access.prepareInstalledMaintenanceExecution!(a.scope,kind);if(r.kind!=="prepared")assert.fail();return r.prepared;},
    async close(){await runner.dispose();await f.close();}};
}

for (const kind of ["observation", "reflection"] as const) test(`installed publication ${kind}: actual worker compares once, saves exact proposal and reopens`, async () => {
  let comparisons = 0, writes = 0, compared: unknown, issued: any;
  const f = await installedWorker(kind, async c => {
    const ids = kind === "observation" ? ["historical", "accepted-0", "accepted-1"] : ["reflection"];
    await c.call("read_memory", { ids });
    const additions = kind === "observation" ? [{ localKey: "summary", text: "Short summary", importance: "high", proposedClassification: { state: "not_configured" }, parentIds: ids }] : [];
    const changes = ids.map(recordId => ({ recordId, action: { action: "remove", reason: kind === "observation" ? "superseded" : "low_value", rationale: "synthetic bounded maintenance", replacements: additions.length ? [{ kind: "addition", localKey: "summary" }] : [] } }));
    assert.equal((await c.call(`record_${kind}_maintenance`, { outcome: "complete", additions, changes })).status, "complete");
    c.turn([]); return c.finish();
  }, store => ({ ...store, async publishOwnerMaintenance(args) { writes++; issued = args; return store.publishOwnerMaintenance(args); } }), false, {
    loadOwnerMaintenanceComparison: async () => ({ async compareOwnerMaintenance(args) { comparisons++; compared = args.proposal; return native.compareOwnerMaintenance(args); } }),
  });
  try {
    const progress = await f.f.progress();
    const result = await f.a.access.publishInstalledMaintenance!(f.a.scope, kind);
    assert.equal(result.status, "saved", JSON.stringify(result)); if (result.status !== "saved") assert.fail();
    assert.equal(comparisons, 1); assert.equal(writes, 1); assert.equal(issued.proposal, compared, "submit the identical compared object");
    assert.ok(Object.isFrozen(issued.proposal)); assert.ok(Object.isFrozen(issued));
    assert.equal(result.batch.digest, issued.expectedComparedDigest);
    const reopened = await f.f.attach();
    const snapshot = ok(await f.f.store.readOwnerActiveMemorySnapshot({ ...f.f.scoped, scope: reopened.scope, owner: f.f.expected.owner, window: f.f.expected.activeWindow, upperRevision: null }));
    assert.ok(!snapshot.active.some(p => p.header.id === f.targetId));
    if (kind === "observation") {
      assert.equal(result.batch.addedIds.length, 1);
      assert.ok(snapshot.active.some(p => p.header.id === result.batch.addedIds[0]));
    }
    assert.deepEqual(await f.f.progress(), progress, "maintenance does not advance extraction cursors");
  } finally { await f.close(); }
});

test("installed publication: dynamic inactive support is delivered by the same worker and the original snapshot is not rebuilt", async () => {
  let snapshotReads = 0, proposal: any;
  const f = await installedWorker("observation", async c => {
    await c.call("read_memory", { ids: ["historical"] });
    const changes = [{ recordId: "historical", action: { action: "restore", rationale: "synthetic original removed support" } },
      ...["accepted-0", "accepted-1"].map(recordId => ({ recordId, action: { action: "remove", reason: "low_value", rationale: "synthetic reduction", replacements: [] } }))];
    assert.equal((await c.call("record_observation_maintenance", { outcome: "complete", additions: [], changes })).status, "complete");
    c.turn([]); return c.finish();
  }, store => ({ ...store,
    async readOwnerActiveMemorySnapshot(args) { snapshotReads++; return store.readOwnerActiveMemorySnapshot(args); },
    async publishOwnerMaintenance(args) { proposal = args.proposal; return store.publishOwnerMaintenance(args); },
  }), false);
  try {
    snapshotReads = 0;
    const result = await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation");
    assert.equal(result.status, "saved", JSON.stringify(result)); assert.equal(snapshotReads, 1);
    assert.ok(!proposal.snapshot.active.some((p: any) => p.header.id === "historical"));
    assert.equal(proposal.fullyRead.find((m: any) => m.record.header.id === "historical").state, "removed");
    const snapshot = ok(await f.f.store.readOwnerActiveMemorySnapshot({ ...f.f.scoped, owner: f.f.expected.owner, window: f.f.expected.activeWindow, upperRevision: null }));
    assert.ok(snapshot.active.some(p => p.header.id === "historical"));
    assert.ok(!snapshot.active.some(p => ["accepted-0", "accepted-1"].includes(p.header.id)));
  } finally { await f.close(); }
});

test("installed publication: no progress consumes trigger, unchanged and no pressure never dispatch", async () => {
  let begins = 0, writes = 0;
  const f = await installedWorker("observation", async c => {
    await c.call("record_observation_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store, async beginOwnerMaintenance(args) { begins++; return store.beginOwnerMaintenance(args); },
    async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); } }), false, {});
  try {
    assert.equal((await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation")).status, "no_progress");
    assert.deepEqual(await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation"), { status: "skipped", reason: "unchanged_trigger" });
    assert.equal(begins, 2); assert.equal(writes, 1); assert.equal(f.calls(), 1);
    await f.a.access.dispose();
    f.f.f.cfg.plugins.entries["observational-memory"].config.memory = { pressureTokens: 1000000, targetTokens: 1 };
    const high = await f.f.attach(f.f.store, f.f.dependencies, { installedMaintenanceWorkers: f.runner, loadOwnerMemoryRendering: async () => native,
      loadInstalledMaintenanceCandidate: async () => native, loadOwnerMaintenanceComparison: async () => native });
    const before = await readFile(f.f.scoped.databasePath);
    assert.deepEqual(await high.access.publishInstalledMaintenance!(high.scope, "observation"), { status: "skipped", reason: "below_pressure" });
    assert.equal(f.calls(), 1); assert.deepEqual(await readFile(f.f.scoped.databasePath), before);
  } finally { await f.close(); }
});

for (const mode of ["committed-lost", "not-issued-lost", "denied-confirmation", "mismatched-readback", "unclassified-error", "known-conflict"] as const) test(`installed publication: ${mode} has no retry or false success`, async () => {
  let writes = 0, reads = 0, failures = 0;
  const f = await installedWorker("reflection", async c => {
    await c.call("record_reflection_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store,
    async publishOwnerMaintenance(args) {
      writes++;
      if (mode === "known-conflict") return { wireVersion: 3, status: "error", code: "MAINTENANCE_CONFLICT" };
      if (mode === "unclassified-error") return { wireVersion: 3, status: "error", code: "INVALID_STORED_DATA" };
      if (mode !== "not-issued-lost") ok(await store.publishOwnerMaintenance(args));
      if (mode === "denied-confirmation") f.f.f.cfg.plugins.entries["observational-memory"].hooks.allowConversationAccess = false;
      throw Error("synthetic lost result");
    },
    async readOwnerMaintenanceBatch(args) {
      reads++; const r = await store.readOwnerMaintenanceBatch(args);
      return mode === "mismatched-readback" && r.status === "ok" && r.result ? { ...r, result: { ...r.result, digest: "0".repeat(64) } } : r;
    },
    async failOwnerMaintenance(args) { failures++; return store.failOwnerMaintenance(args); },
  }), false, {});
  try {
    const result = await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection");
    assert.equal(result.status, mode === "committed-lost" ? "no_progress" : mode === "known-conflict" ? "failed" : "unconfirmed", JSON.stringify(result));
    assert.equal(writes, 1); assert.equal(reads, ["committed-lost", "not-issued-lost", "mismatched-readback", "unclassified-error"].includes(mode) ? 1 : 0);
    assert.equal(failures, mode === "known-conflict" ? 1 : 0, "unknown publication must never fail or retry the attempt");
  } finally { await f.close(); }
});

for (const lostFailure of [false, true]) test(`installed publication: worse proposal fails once, lost failure receipt=${lostFailure} stays uncertain`, async () => {
  let comparisons = 0, writes = 0, failures = 0;
  const f = await installedWorker("observation", async c => {
    const recorded = await c.call("record_observation_maintenance", { outcome: "complete", additions: [{ localKey: "worse", text: "synthetic extra text ".repeat(100),
      importance: "high", proposedClassification: { state: "not_configured" }, parentIds: ["historical", "accepted-0"] }], changes: [] });
    assert.equal(recorded.status, "complete");
    c.turn([]); return c.finish();
  }, store => ({ ...store,
    async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); },
    async failOwnerMaintenance(args) { failures++; const result = await store.failOwnerMaintenance(args); if (lostFailure) throw Error("synthetic lost failure receipt"); return result; },
  }), false, { loadOwnerMaintenanceComparison: async () => ({ async compareOwnerMaintenance(args) { comparisons++; return native.compareOwnerMaintenance(args); } }) });
  try {
    assert.deepEqual(await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation"), { status: lostFailure ? "unconfirmed" : "failed" });
    assert.equal(comparisons, 1); assert.equal(writes, 0); assert.equal(failures, 1);
  } finally { await f.close(); }
});

for (const committed of [false, true]) test(`installed publication: lost begin committed=${committed} uses one exact attempt read, never a new attempt`, async () => {
  let begins = 0, reads = 0, writes = 0, issued: any;
  const f = await installedWorker("observation", async c => {
    await c.call("record_observation_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store,
    async beginOwnerMaintenance(args) { begins++; issued = args; if (committed) ok(await store.beginOwnerMaintenance(args)); throw Error("synthetic lost begin"); },
    async readOwnerMaintenanceAttempt(args) { reads++; assert.equal(args.attemptId, issued.attemptId); assert.equal(args.window, issued.snapshot.window); return store.readOwnerMaintenanceAttempt(args); },
    async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); },
  }), false, {});
  try {
    assert.equal((await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation")).status, committed ? "no_progress" : "unconfirmed");
    assert.equal(begins, 1); assert.equal(reads, 1); assert.equal(writes, Number(committed)); assert.equal(f.calls(), Number(committed));
  } finally { await f.close(); }
});

for (const fault of ["abandoned-begin", "absent-begin", "failed", "absent-publish", "committed-publish", "unreadable"] as const)
  test(`installed publication: later ordinary wake reconciles ${fault} without replay or self-retry`, async () => {
    let wake = 0, begins = 0, writes = 0, attemptReads = 0, batchReads = 0;
    const f = await installedWorker("reflection", async c => {
      await c.call("record_reflection_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
    }, store => ({ ...store,
      async beginOwnerMaintenance(args) {
        begins++;
        if (fault === "unreadable" && wake === 1) return { wireVersion: 3, status: "error", code: "INVALID_STORED_DATA" };
        if (wake === 0 && (fault === "abandoned-begin" || fault === "absent-begin")) {
          if (fault === "abandoned-begin") ok(await store.beginOwnerMaintenance(args));
          throw Error("synthetic lost begin response");
        }
        return store.beginOwnerMaintenance(args);
      },
      async readOwnerMaintenanceAttempt(args) {
        attemptReads++;
        // The abandoned begin cannot be confirmed on the first invocation.
        if (wake === 0 && fault === "abandoned-begin") throw Error("synthetic unavailable attempt read");
        return store.readOwnerMaintenanceAttempt(args);
      },
      async publishOwnerMaintenance(args) {
        writes++;
        if (wake === 0) {
          if (fault === "failed") return { wireVersion: 3, status: "error", code: "MAINTENANCE_CONFLICT" };
          if (fault === "committed-publish") ok(await store.publishOwnerMaintenance(args));
          throw Error("synthetic lost publish response");
        }
        return store.publishOwnerMaintenance(args);
      },
      async readOwnerMaintenanceBatch(args) {
        batchReads++;
        if (fault === "unreadable") throw Error("synthetic unavailable batch read");
        return store.readOwnerMaintenanceBatch(args);
      },
    }), false, {});
    try {
      const first = await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection");
      assert.equal(first.status, fault === "failed" ? "failed" : fault === "committed-publish" ? "no_progress" : "unconfirmed");
      assert.equal(begins, 1); assert.equal(writes, fault.endsWith("begin") ? 0 : 1);
      assert.equal(attemptReads, fault.endsWith("begin") ? 1 : 0);
      assert.equal(batchReads, ["absent-publish", "committed-publish", "unreadable"].includes(fault) ? 1 : 0);
      const before = f.calls();
      await new Promise<void>(resolve => setImmediate(resolve));
      assert.equal(f.calls(), before, "completion cannot self-retry");
      wake = 1;
      const second = await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection");
      assert.equal(second.status, fault === "committed-publish" ? "skipped" : fault === "unreadable" ? "unconfirmed" : "no_progress", JSON.stringify(second));
      assert.equal(f.calls(), before + Number(!["committed-publish", "unreadable"].includes(fault)));
      if (fault === "unreadable") {
        assert.equal(writes, 1, "still-unknown storage cannot grant a blind write");
        wake = 2;
        assert.equal((await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection")).status, "no_progress");
      }
      const savedWrites = writes;
      assert.deepEqual(await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection"), { status: "skipped", reason: "unchanged_trigger" });
      assert.equal(writes, savedWrites, "durable checkpoint prevents duplicate publication");
    } finally { await f.close(); }
  });

for (const mutation of ["UPDATE maintenance_attempts SET outcome='failed',batch_id=NULL", "DELETE FROM maintenance_attempts"]) {
  test(`installed publication: actual addon refuses inconsistent committed receipt reclaim: ${mutation}`, async () => {
    let writes = 0, begins = 0, beginCode: string | undefined;
    const f = await installedWorker("reflection", async c => {
      await c.call("record_reflection_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
    }, store => ({ ...store,
      async beginOwnerMaintenance(args) { begins++; const r = await store.beginOwnerMaintenance(args); if (r.status === "error") beginCode = r.code; return r; },
      async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); },
    }), false, {});
    try {
      const first = await f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection");
      assert.equal(first.status, "no_progress"); if (first.status !== "no_progress") assert.fail();
      const db = new DatabaseSync(f.f.scoped.databasePath);
      const original = db.prepare("SELECT result FROM maintenance_batches").all();
      db.exec(mutation); db.close();
      const before = await readFile(f.f.scoped.databasePath);
      const reopened = await f.f.attach(f.a.input.store, f.f.dependencies, { installedMaintenanceWorkers: f.runner, loadOwnerMemoryRendering: async () => native,
        loadInstalledMaintenanceCandidate: async () => native, loadOwnerMaintenanceComparison: async () => native });
      assert.deepEqual(await reopened.access.publishInstalledMaintenance!(reopened.scope, "reflection"), { status: "unconfirmed" });
      assert.equal(f.calls(), 1, "inconsistent committed receipt cannot grant another worker");
      assert.equal(writes, 1, "inconsistent committed receipt cannot publish again");
      assert.equal(begins, 2); assert.equal(beginCode, "INVALID_STORED_DATA");
      // Owner readback joins the exact terminal attempt. A missing matching row
      // is a storage refusal, never permission to replay the preserved batch.
      assert.deepEqual(await f.f.store.readOwnerMaintenanceBatch({ ...f.f.scoped, owner: f.f.expected.owner, window: f.f.expected.activeWindow,
        batchId: first.batch.batchId, expectedDigest: first.batch.digest }), { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" });
      assert.deepEqual(await readFile(f.f.scoped.databasePath), before);
      const after = new DatabaseSync(f.f.scoped.databasePath);
      assert.deepEqual(after.prepare("SELECT result FROM maintenance_batches").all(), original); after.close();
    } finally { await f.close(); }
  });
}

test("installed publication: closure joins the issued publication and cannot confirm after revocation", async () => {
  const entered = gate(), release = gate(); let writes = 0, reads = 0;
  const f = await installedWorker("reflection", async c => {
    await c.call("record_reflection_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store,
    async publishOwnerMaintenance(args) { writes++; const result = await store.publishOwnerMaintenance(args); entered.release(); await release.promise; return result; },
    async readOwnerMaintenanceBatch(args) { reads++; return store.readOwnerMaintenanceBatch(args); },
  }), false, {});
  try {
    const run = f.a.access.publishInstalledMaintenance!(f.a.scope, "reflection");
    await entered.promise;
    let joined = false; const closing = f.a.access.dispose().then(() => { joined = true; });
    await new Promise<void>(resolve => setImmediate(resolve)); assert.equal(joined, false);
    release.release(); assert.deepEqual(await run, { status: "unconfirmed" }); await closing;
    assert.equal(joined, true); assert.equal(writes, 1); assert.equal(reads, 0);
  } finally { release.release(); await f.close(); }
});

test("installed publication: exact write invalidation during later evidence renewals prevents issue", async () => {
  let compared = false, revoked = false, writes = 0;
  const active = new Set<() => void>();
  const f = await installedWorker("reflection", async c => {
    await c.call("record_reflection_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store, async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); } }), false, {});
  try {
    const result = await runSessionInstalledMaintenancePublication({ ...f.a.input, recordKind: "reflection", loadRendering: async () => native, loadCandidate: async () => native,
      loadComparison: async () => ({ async compareOwnerMaintenance(args) { const result = await native.compareOwnerMaintenance(args); compared = true; return result; } }),
      subscribe(invalidate) {
        if (compared && !revoked && active.size) { revoked = true; [...active][0](); }
        if (compared) active.add(invalidate);
        const unsubscribe = f.a.input.subscribe(invalidate);
        return () => { active.delete(invalidate); unsubscribe(); };
      },
    }, f.runner);
    assert.equal(compared, true); assert.equal(revoked, true); assert.equal(writes, 0);
    assert.equal(result.status, "failed"); assert.equal(active.size, 0);
  } finally { await f.close(); }
});

test("installed publication: comparison-time original terminal-source revocation withholds write and failure compensation", async () => {
  let revoke = false, checks = 0, writes = 0, failures = 0, comparisons = 0;
  const f = await installedWorker("observation", async c => {
    await c.call("read_memory", { ids: ["historical"] });
    await c.call("record_observation_maintenance", { outcome: "complete", additions: [], changes: [] }); c.turn([]); return c.finish();
  }, store => ({ ...store,
    async readMemoryOwnerBinding(args) {
      const r = await store.readMemoryOwnerBinding(args);
      if (revoke && args.scope.nativeGeneration === null && r.status === "ok") { checks++; return { ...r, result: { ...r.result, activeWindow: "2" } }; }
      return r;
    },
    async publishOwnerMaintenance(args) { writes++; return store.publishOwnerMaintenance(args); },
    async failOwnerMaintenance(args) { failures++; return store.failOwnerMaintenance(args); },
  }), false, { loadOwnerMaintenanceComparison: async () => ({ async compareOwnerMaintenance(args) { comparisons++; const r = await native.compareOwnerMaintenance(args); revoke = true; return r; } }) });
  try {
    const result = await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation");
    assert.deepEqual(result, { status: "refused" }); assert.equal(comparisons, 1); assert.ok(checks > 0);
    assert.equal(writes, 0); assert.equal(failures, 0);
  } finally { await f.close(); }
});

test("installed publication: pre-begin denied lifecycle performs no maintenance write or dispatch", async () => {
  let begins = 0;
  const f = await installedWorker("observation", async () => assert.fail("denied worker dispatched"), store => ({ ...store,
    async beginOwnerMaintenance(args) { begins++; return store.beginOwnerMaintenance(args); },
  }), false, {});
  try {
    f.f.f.cfg.plugins.entries["observational-memory"].hooks.allowConversationAccess = false;
    assert.deepEqual(await f.a.access.publishInstalledMaintenance!(f.a.scope, "observation"), { status: "refused" });
    assert.equal(begins, 0); assert.equal(f.calls(), 0);
  } finally { await f.close(); }
});

for(const kind of ["observation","reflection"] as const)test(`installed worker ${kind}: search, full read, validation and record share exact paired accounting without publication`,async()=>{
  let saved:Context|undefined,phase="before dispatch";
  const f=await installedWorker(kind,async c=>{
    saved=c;phase="search";assert.equal(c.p.terminalReplyExpectation,"optional");
    assert.equal(c.runner.toolFactory({...c.p,runId:"foreign"}),null);
    const result=await c.call("search_memory",{query:"query",state:"inactive"});assert.equal(result.status,"ok");assert.equal(result.hits.length,1);const id=result.hits[0].id;
    phase="preflight";assert.equal(result.hits[0].citable,false);
    assert.equal((await c.call(`validate_${kind}_maintenance`,{ids:[id]})).status,"error");
    phase="read";const read=await c.call("read_memory",{ids:[id]});assert.equal(read.status,"ok");assert.ok(read.page.nodes.some((n:any)=>n.kind==="record"&&n.id===id));
    assert.equal((await c.call(`validate_${kind}_maintenance`,{ids:[id]})).status,"ok");
    assert.equal((await c.call(`record_${kind}_maintenance`,{outcome:"complete",additions:[],changes:[{recordId:id,action:{action:"restore",rationale:"synthetic exact full read"}}]})).status,"complete");
    phase="stop";c.turn([]);return c.finish();
  });
  try{
    const before=await readFile(f.f.scoped.databasePath), ticket=await f.ticket();
    const result=await f.runner.runInstalledMaintenance(ticket);assert.equal(result.status,"finished",`${phase} ${JSON.stringify(result)}`);if(result.status!=="finished")assert.fail();
    assert.equal(result.result.stage,"installed_maintenance");assert.equal(result.result.binding.recordKind,kind);assert.equal(result.result.changes[0].target.id,f.targetId);
    assert.equal(result.fullReads.length,1);assert.equal(result.fullReads[0].body.header.kind,kind);assert.equal(result.fullReads[0].body.header.id,f.targetId);
    assert.equal(result.preparedInput.profile,"openclaw-2026.11.5-installed-maintenance-input-v1");assert.equal(result.accounting.calls,6);assert.equal(result.accounting.toolCalls,5);assert.equal(result.responses.calls,6);
    assert.equal(result.accounting.observations.filter(o=>o.kind==="tool-return").length,5);assert.equal(result.accounting.observations.filter(o=>o.kind==="tool-observation").length,5);
    assert.deepEqual(result.delivery.deliveries.map(r=>r.tool),["search_memory","read_memory"]);assert.ok(result.delivery.evidence.some(e=>e.kind==="owner_excerpt"&&e.citable===false));assert.ok(result.delivery.evidence.some(e=>e.kind==="terminal_source"));
    assert.equal(result.delivery.invocationId,result.preparedInput.runId);assert.equal((await f.runner.runInstalledMaintenance(ticket)).status,"error");
    assert.equal((await f.runner.runInstalledMaintenance({} as any)).status,"error");
    await assert.rejects(saved!.tools[0].execute("call_late",{query:"query"}));assert.deepEqual(await readFile(f.f.scoped.databasePath),before);
  }finally{await f.close();}
});

test("installed worker refuses missing pairing, wrong route/terminal, incomplete submission and stale consent",async()=>{
  for(const mode of ["pairing","route","terminal","incomplete","stale"] as const){
    let stale=()=>{};
    const f=await installedWorker("observation",async c=>{
      if(mode==="pairing"){await c.call("search_memory",{query:"query"},{observe:false});c.turn([]);return c.finish();}
      await c.call("record_observation_maintenance",mode==="incomplete"?{outcome:"incomplete"}:{outcome:"complete",additions:[],changes:[]});c.turn([]);
      const report=c.finish();if(mode==="route")report.meta.agentMeta.terminalReceipt.effective={provider:"foreign",model:"foreign"};
      if(mode==="terminal")report.meta.completion.finishReason="length";if(mode==="stale")stale();return report;
    });
    try{stale=()=>{f.f.f.cfg.plugins.entries["observational-memory"].hooks.allowConversationAccess=false;};
      const ticket=await f.ticket(), before=await readFile(f.f.scoped.databasePath), result=await f.runner.runInstalledMaintenance(ticket);
      assert.equal(result.status,"error",mode);assert.equal(f.calls(),1);assert.deepEqual(await readFile(f.f.scoped.databasePath),before);
    }finally{await f.close();}
  }
});

test("installed worker reauthorizes each delivered source owner independently before feedback and draft return",async()=>{
  let revoke=false,checks=0;
  const f=await installedWorker("observation",async c=>{await c.call("read_memory",{ids:["historical"]});revoke=true;
    await c.call("record_observation_maintenance",{outcome:"complete",additions:[],changes:[]});c.turn([]);return c.finish();},store=>({...store,async readMemoryOwnerBinding(r){const reply=await store.readMemoryOwnerBinding(r);
      if(revoke&&r.scope.nativeGeneration===null&&reply.status==="ok"){checks++;return {...reply,result:{...reply.result,activeWindow:"2"}};}return reply;}}));
  try{const before=await readFile(f.f.scoped.databasePath),result=await f.runner.runInstalledMaintenance(await f.ticket());assert.equal(result.status,"error");assert.ok(checks>0);assert.deepEqual(await readFile(f.f.scoped.databasePath),before);}finally{await f.close();}
});

test("installed worker final handoff rechecks delivered source authority after outer renewals and awaited teardown",async()=>{
  // All policy, lifecycle, model and embedding operations are local synthetic
  // doubles. Only status is asserted on refusal; no protected output is shown.
  for(const mode of ["allowed","outer-denial","teardown-denial"] as const){
    let finished=false,sourceAfterFinish=false,armed=false,denied=false,teardownEntered=false,lateChecks=0;
    const f=await installedWorker("observation",async c=>{
      await c.call("read_memory",{ids:["historical"]});
      await c.call("record_observation_maintenance",{outcome:"complete",additions:[],changes:[]});c.turn([]);return c.finish();
    },store=>({...store,async readMemoryOwnerBinding(r){
      const reply=await store.readMemoryOwnerBinding(r);
      if(finished&&r.scope.nativeGeneration===null){sourceAfterFinish=true;if(armed)lateChecks++;}
      if(denied&&r.scope.nativeGeneration===null&&reply.status==="ok")return {...reply,result:{...reply.result,activeWindow:"2"}};
      return reply;
    }}),false);
    try{
      const resolver=f.f.f.api.runtime.modelConfig.resolveDefaultModelForAgent;
      f.f.f.api.runtime.modelConfig.resolveDefaultModelForAgent=function(...args:any[]){
        if(sourceAfterFinish){armed=true;if(mode==="outer-denial")denied=true;}
        return resolver.apply(this,args);
      };
      const input={...f.a.input,recordKind:"observation" as const,loadRendering:async()=>native,
        loadCandidate:async()=>({...native,async prepareInstalledMaintenanceCandidate(r:Parameters<typeof native.prepareInstalledMaintenanceCandidate>[0]){
          const c=await native.prepareInstalledMaintenanceCandidate(r);if(c.status!=="candidate")return c;
          return {...c,recorder:{...c.recorder,async finish(...args:Parameters<typeof c.recorder.finish>){const result=await c.recorder.finish(...args);finished=true;return result;}}};
        }}),
        subscribe(invalidate:()=>void){const unsubscribe=f.a.input.subscribe(invalidate);return ()=>{
          unsubscribe();
          if(armed&&!teardownEntered){teardownEntered=true;if(mode==="teardown-denial")denied=true;}
        };}};
      const ticket=await prepareSessionInstalledMaintenance(input,f.runner);assert.equal(ticket.kind,"prepared");if(ticket.kind!=="prepared")assert.fail();
      const before=await readFile(f.f.scoped.databasePath),result=await f.runner.runInstalledMaintenance(ticket.prepared);
      assert.equal(armed,true);assert.equal(teardownEntered,true);assert.ok(lateChecks>0,"source grant must be checked after the outer attachment renewals");
      assert.equal(result.status,mode==="allowed"?"finished":"error");
      if(result.status==="finished"){assert.equal(result.fullReads.length,1);assert.ok(result.delivery.evidence.some(e=>e.kind==="terminal_source"));}
      else assert.deepEqual(result,{status:"error",code:"POLICY_REFUSED"});
      assert.deepEqual(await readFile(f.f.scoped.databasePath),before);
    }finally{await f.close();}
  }
});

test("installed worker accounts and guards an explicitly unavailable search without embedding traffic",async()=>{
  const f=await installedWorker("observation",async c=>{const result=await c.call("search_memory",{query:"query"});assert.deepEqual(result,{status:"unavailable",code:"disabled",cut:result.cut});
    await c.call("record_observation_maintenance",{outcome:"complete",additions:[],changes:[]});c.turn([]);return c.finish();},store=>store,false);
  try{const before=await readFile(f.f.scoped.databasePath),result=await f.runner.runInstalledMaintenance(await f.ticket());assert.equal(result.status,"finished",JSON.stringify(result));if(result.status!=="finished")assert.fail();
    assert.equal(result.accounting.toolCalls,2);assert.equal(result.delivery.deliveries[0].tool,"search_memory");assert.deepEqual(result.delivery.evidence,[]);assert.equal(f.f.requests.length,0);assert.deepEqual(await readFile(f.f.scoped.databasePath),before);
  }finally{await f.close();}
});

test("installed worker tickets bind one fixed consumer and reject a non-Responses route before dispatch",async()=>{
  const f=await installedWorker("observation",async c=>{await c.call("record_observation_maintenance",{outcome:"complete",additions:[],changes:[]});c.turn([]);return c.finish();});
  const foreign=createNativeStageWorkers({config:f.a.config,binding:native,signal:f.f.f.host.signal,environment:target,host:{profileApi:f.f.f.api,currentConfig:()=>f.f.f.cfg,resolveAgentWorkspaceDir:()=>f.f.f.root,resolveDefaultModelForAgent:()=>({provider:"synthetic",model:"synthetic"}),runEmbeddedAgent:async()=>assert.fail("wrong fixed consumer dispatched")}});
  try{const ticket=await f.ticket();assert.equal((await foreign.runInstalledMaintenance(ticket)).status,"error");assert.equal(f.calls(),0);
    assert.equal((await f.runner.runInstalledMaintenance(ticket)).status,"finished");
    f.f.f.cfg.models={providers:{synthetic:{api:"openai-completions"}}};await assert.rejects(f.ticket());assert.equal(f.calls(),1);
  }finally{await foreign.dispose();await f.close();}
});

test("installed worker settlement closes late tool admission and joins its already-issued native read",async()=>{
  const entered=gate(),release=gate();let hold=false,bodies=0,leaked=false;
  const f=await installedWorker("observation",async c=>{void c.call("read_memory",{ids:["historical"]}).then(()=>{leaked=true;},()=>{});await entered.promise;return c.finish();},store=>({...store,async readOwnerRecordBound(r){const result=await store.readOwnerRecordBound(r);if(hold){bodies++;entered.release();await release.promise;}return result;}}));
  try{const ticket=await f.ticket(), before=await readFile(f.f.scoped.databasePath);hold=true;
    let completed=false;const pending=f.runner.runInstalledMaintenance(ticket).then(r=>{completed=true;return r;});await entered.promise;await new Promise<void>(resolve=>setImmediate(resolve));assert.equal(completed,false);
    release.release();assert.equal((await pending).status,"error");assert.equal(bodies,1);assert.equal(leaked,false);assert.deepEqual(await readFile(f.f.scoped.databasePath),before);
  }finally{release.release();await f.close();}
});

test("installed search delivery checks ordered actual excerpts and requires distinct bilateral search capability",async()=>{
  const f=await fixture();
  try{
    const a=await f.attach();available(await a.index.indexPage(pageRequest));const p=await prepared(a), producer=await createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:a.config,live:a.input.live});
    const product=await producer.search({query:"query"}), identity=p.pressure.identity, checked=checkedSearchResult(product,identity,8);assert.ok(checked.evidence.length>1);
    for(const mode of ["snippet","order","owner","citable"] as const){const changed:any=structuredClone(product);
      if(mode==="snippet")changed.value.hits[0].snippet="substituted";if(mode==="order")changed.value.hits.reverse();
      if(mode==="owner")changed.inventory[0].identity.owner.sessionId="foreign";if(mode==="citable")changed.value.hits[0].citable=true;
      changed.resultBytes=Buffer.byteLength(JSON.stringify(changed.value));changed.resultDigest=inputHash(JSON.stringify(changed.value));assert.throws(()=>checkedSearchResult(changed,identity,8));
    }
    const scope={...a.scope,nativeGeneration:a.scope.nativeGeneration??undefined},initial=maintenanceDisclosureRequest(p.candidate,scope,{agentId:"om-worker",provider:"synthetic",model:"synthetic"});
    const delivery:InstalledMaintenanceToolDeliveryRequest["delivery"]={version:1,initial,invocationId:"synthetic",callId:"call_synthetic|fc_synthetic",projectedCallId:responsesToolId("call_synthetic|fc_synthetic"),tool:"search_memory",argumentsDigest:deliveryHash("arguments",{query:"query"}),outputBytes:product.resultBytes,outputDigest:product.resultDigest,evidence:checked.evidence,evidenceDigest:deliveryHash("evidence",checked.evidence),part:"owner",selected:null};
    const request:InstalledMaintenanceToolDeliveryRequest={action:"installed_maintenance_tool_delivery",delivery,manifest:[{kind:"read",id:"om-installed-maintenance-tool-delivery-v1",scope,contentDigest:deliveryCommitment(delivery),classification:{kind:"not_configured"}}]};
    const host:PolicyHost={apiVersion:3,installedMaintenanceDisclosureVersion:1,installedMaintenanceToolDeliveryVersion:1,installedMaintenanceSearchDeliveryVersion:1,
      resolvePolicyContext:()=>({scope,policyRevision:"test",classificationMode:"not_configured",trustedCaller:"observational-memory"}),authorizeAccess:b=>({status:canonical(b.request)===canonical(request)?"allowed":"denied"}),attachExposure:()=>({status:"denied"}),resolveStorage:()=>({status:"denied"}),subscribeInvalidation:()=>()=>{}};
    const {installedMaintenanceSearchDeliveryVersion:_search,...oldPolicy}=standalonePolicyFactory.create();let effects=0;
    for(const [h,policy,allowed] of [[host,standalonePolicyFactory,true],[{...host,installedMaintenanceSearchDeliveryVersion:undefined},standalonePolicyFactory,false],[host,{apiVersion:3 as const,create:()=>oldPolicy},false]] as const){
      const made=createPolicyBoundary(scope,h,policy);if(made.status!=="allowed")assert.fail();try{const result=await made.value.guard(request,()=>{effects++;});assert.equal(result.status==="allowed",allowed);}finally{made.value.dispose();}}
    assert.equal(effects,1);p.dispose();
  }finally{await f.close();}
});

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

test("installed search preparation: removed historical and opposite-kind hits are bounded noncitable excerpts at both candidate kinds' cuts",async()=>{
  const long="雪😀".repeat(200), f=await fixture(2,false,true,{historical:long},"historical");
  try {
    const w=watch(f), a=await f.attach({...w.store,readOwnerActiveMemorySnapshot:f.store.readOwnerActiveMemorySnapshot});
    available(await a.index.indexPage(pageRequest));const before=await f.progress(), puts=w.counts.put;
    for(const kind of ["observation","reflection"] as const){
      const p=await prepared(a,kind), tool=await createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:a.config,live:a.input.live});
      assert.equal((await p.candidate.recorder.preflight(["historical"])).status,"error");
      const reads=w.counts.bodies, removed=await tool.search({query:"query",state:"inactive"});
      assert.equal(removed.value.status,"ok");if(removed.value.status!=="ok")assert.fail();
      assert.equal(removed.value.cut,p.pressure.identity.cut);assert.equal(removed.value.availability,"partial");
      assert.ok(removed.value.partialReasons.includes("filtered_bounded_top_set"));assert.equal(w.counts.bodies,reads+1,"filtered hits do not hydrate bodies");
      assert.equal(removed.value.hits.length,1);const item=removed.value.hits[0];
      assert.deepEqual([item.id,item.kind,item.state,item.citable,item.excerpt],["historical","observation","removed",false,true]);
      assert.ok(Buffer.byteLength(item.snippet)<=512);assert.ok(item.snippet.isWellFormed());assert.ok(long.startsWith(item.snippet));
      assert.equal(removed.inventory[0].itemDigest,inputHash(JSON.stringify(item)));assert.equal(removed.inventory[0].itemBytes,Buffer.byteLength(JSON.stringify(item)));
      assert.deepEqual(removed.inventory[0].identity,p.pressure.identity);assert.equal(removed.inventory[0].membership.state,"removed");
      assert.equal("record" in removed.inventory[0].membership,false);assert.equal("body" in removed.inventory[0],false);assert.equal("reference" in removed.inventory[0],false);
      assert.equal(removed.resultDigest,inputHash(JSON.stringify(removed.value)));assert.equal(removed.resultBytes,Buffer.byteLength(JSON.stringify(removed.value)));
      assert.equal(JSON.stringify(removed.value).includes(a.input.identity.nativeStoreId),false);assert.equal(JSON.stringify(removed.value).includes(long),false);
      const opposite=await tool.search({query:"query",kind:kind==="observation"?"reflection":"observation",state:"all",limit:8});
      assert.equal(opposite.value.status,"ok");if(opposite.value.status!=="ok")assert.fail();assert.ok(opposite.value.hits.length>0);
      assert.ok(opposite.value.hits.every(h=>h.kind!==kind&&h.citable===false));
      if(kind==="observation"){assert.equal(opposite.value.hits[0].excerpt,false,"a complete short excerpt still is not support");}
      assert.equal((await p.candidate.recorder.preflight(["historical"])).status,"error","search never registers full reads");
      assert.equal(w.counts.put,puts,"search never indexes or writes");p.dispose();
    }
    assert.deepEqual(await f.progress(),before);
  } finally {await f.close();}
});

test("installed search preparation: missing/post-cut vectors and disabled embeddings are explicit; schema and captured call/result limits bound work",async()=>{
  const f=await fixture();
  try {
    f.f.cfg.plugins.entries["observational-memory"].config.maintenance={search:{maxCalls:1,maxResults:1}};
    const w=watch(f), a=await f.attach({...w.store,readOwnerActiveMemorySnapshot:f.store.readOwnerActiveMemorySnapshot}), old=await prepared(a);
    available(await a.index.indexPage(pageRequest));
    const tool=await createInstalledMaintenanceSearch({maintenance:old,index:a.index,config:a.config,live:a.input.live}), before=f.requests.length, reads=w.counts.bodies;
    for(const args of [{query:"query",limit:9},{query:"query",kind:"source"},{query:" "},{query:"query",owner:old.pressure.identity.owner}])await assert.rejects(tool.search(args),/invalid_tool_arguments/);
    assert.equal(f.requests.length,before);
    const missing=await tool.search({query:"query"});assert.equal(missing.value.status,"ok");if(missing.value.status!=="ok")assert.fail();
    assert.equal(missing.value.cut,old.pressure.identity.cut);assert.equal(missing.value.missing,4);assert.deepEqual(missing.value.hits,[]);assert.ok(missing.value.partialReasons.includes("missing_vectors"));assert.deepEqual(missing.inventory,[]);assert.equal(w.counts.bodies,reads);
    const calls=f.requests.length, limited=await tool.search({query:"query"});assert.equal(limited.value.status,"unavailable");if(limited.value.status!=="unavailable")assert.fail();assert.equal(limited.value.code,"search_limit");assert.equal(f.requests.length,calls);
    const fresh=await prepared(a), next=await createInstalledMaintenanceSearch({maintenance:fresh,index:a.index,config:a.config,live:a.input.live}), found=await next.search({query:"query",limit:8});
    assert.equal(found.value.status,"ok");if(found.value.status!=="ok")assert.fail();assert.equal(found.value.hits.length,1);assert.equal(found.value.availability,"partial");
    old.dispose();fresh.dispose();await a.index.dispose();await a.access.dispose();delete f.f.cfg.plugins.entries["observational-memory"].config.embeddings;
    const b=await f.attach(), p=await prepared(b), disabled=await createInstalledMaintenanceSearch({maintenance:p,index:b.index,config:b.config,live:b.input.live}), count=f.requests.length;
    const result=await disabled.search({query:"query"});assert.equal(result.value.status,"unavailable");if(result.value.status!=="unavailable")assert.fail();assert.equal(result.value.code,"disabled");assert.deepEqual(result.inventory,[]);assert.equal(f.requests.length,count);
  } finally {await f.close();}
});

test("installed search preparation: foreign attachments are refused even at identical cuts; stale and denied reads release no excerpts",async()=>{
  const f=await fixture(), foreign=await fixture();
  try {
    const a=await f.attach(), b=await foreign.attach(), p=await prepared(a);
    assert.equal(p.pressure.identity.cut,(await foreign.range()).upperRevision);
    await assert.rejects(createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:{...a.config,maintenance:{search:{maxCalls:999,maxResults:8}}},live:a.input.live}),/OM_INSTALLED_MAINTENANCE_SEARCH_REFUSED/);
    await assert.rejects(createInstalledMaintenanceSearch({maintenance:p,index:b.index,config:a.config,live:a.input.live}),/OM_INSTALLED_MAINTENANCE_SEARCH_REFUSED/);
    assert.equal(f.requests.length,0);assert.equal(foreign.requests.length,0);
    const tool=await createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:a.config,live:a.input.live});f.f.setSession("replacement");
    await assert.rejects(tool.search({query:"query"}));assert.equal(f.requests.length,0);
  } finally {await f.close();await foreign.close();}
  const denied=await fixture();
  try {
    let refuse=false,bodies=0;
    const a=await denied.attach({...denied.store,async readOwnerMemberships(r){const reply=await denied.store.readOwnerMemberships(r);return refuse&&reply.status==="ok"?{...reply,result:[]}:reply;},async readOwnerRecordBound(r){bodies++;return denied.store.readOwnerRecordBound(r);}});
    available(await a.index.indexPage(pageRequest));const p=await prepared(a), tool=await createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:a.config,live:a.input.live}), before=bodies;
    refuse=true;await assert.rejects(tool.search({query:"query"}));assert.equal(bodies,before,"refused membership must not load a body");
  } finally {await denied.close();}
});

test("installed search preparation: cancellation or invocation disposal during a selected read withholds all excerpts and stops the tail",async()=>{
  for(const stop of ["cancel","dispose"] as const){
    const f=await fixture(),entered=gate(),release=gate(),controller=new AbortController();let hold=false,bodies=0;
    try {
      const a=await f.attach({...f.store,
        async readOwnerMemberships(r){const result=await f.store.readOwnerMemberships(r);if(hold&&stop==="cancel"){entered.release();await release.promise;}return result;},
        async readOwnerRecordBound(r){bodies++;const result=await f.store.readOwnerRecordBound(r);if(hold&&stop==="dispose"){entered.release();await release.promise;}return result;}});
      available(await a.index.indexPage(pageRequest));const p=await prepared(a), tool=await createInstalledMaintenanceSearch({maintenance:p,index:a.index,config:a.config,live:a.input.live,signal:controller.signal}), before=bodies;
      hold=true;const pending=tool.search({query:"query"}), rejected=assert.rejects(pending);await entered.promise;
      if(stop==="cancel")controller.abort();else p.dispose();release.release();await rejected;
      assert.equal(bodies,before+(stop==="dispose"?1:0));const calls=f.requests.length;
      await assert.rejects(tool.search({query:"query"}));assert.equal(f.requests.length,calls,"cancelled/closed queries never continue");
    } finally {release.release();await f.close();}
  }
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
