import assert from "node:assert/strict";
import { chmod, readFile, readdir, rename, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { InputManifest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { MemoryRecord, ObserverInput, ReflectorInput, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { addonPath, captureFixture, actualStore, gate, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import { prepareEmbedding } from "./embeddings.ts";
import type { SessionAccess, SessionActivation } from "./session-access.ts";

const memoryView = loadNativeBinding(addonPath);
const activation = (): SessionActivation => ({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" });
type Fixture = Awaited<ReturnType<typeof captureFixture>>;
async function attach(f: Fixture, store: RuntimeStore = actualStore()): Promise<SessionAccess> {
  const attached = await createSessionAccess(activation(), { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store, loadMemoryView: async () => memoryView });
  assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
  return attached.binding;
}
function manifest(input: ObserverInput | ReflectorInput): InputManifest {
  const scope: PolicyScope = { ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined };
  return "messages" in input
    ? input.messages.map(m => ({ kind: "source", id: m.binding.source.entryId, scope, contentDigest: m.binding.source.contentDigest, classification: { kind: "not_configured" } }))
    : input.observations.map(o => ({ kind: "observation", id: o.record.id, scope, contentDigest: o.contentDigest, classification: o.record.metadata.admittedClassification }));
}
function observation(input: ObserverInput): MemoryRecord {
  return { id: "observation", text: "Fixture observation of the complete accepted turn.", metadata: {
    sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
    proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "fixture", explanation: null,
  }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } };
}

test("activation is snapshotted, missing storage is explicit and policy/current identity deny before SQL", async () => {
  for (const kind of ["absent", "required", "custom", "disabled", "changed-config", "agent", "key", "session", "store", "unassociated", "permissions"] as const) {
    const f = await captureFixture(); let calls = 0;
    try {
      const a = activation();
      if (kind === "disabled") f.cfg.plugins.entries["observational-memory"].config.enabled = false;
      if (kind === "changed-config") f.cfg.plugins.entries["observational-memory"].config.context = { recentTokens: 123 };
      if (kind === "agent") (a as any).agentId = "om-worker";
      if (kind === "key") (a as any).sessionKey = "main";
      if (kind === "session") (a as any).sessionId = "foreign";
      if (kind === "store" || kind === "unassociated" || kind === "permissions") {
        const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
        if (kind === "store") (a as any).storePath = f.stateRoot;
        if (kind === "unassociated") f.setInventory([f.legacyStore]);
        if (kind === "permissions") await chmod(join(f.stateRoot, "observational-memory", "main", "source-store-binding.json"), 0o644);
      }
      const invoke = () => createSessionAccess(a, { host: f.host, config: f.config, environment: target,
        policy: kind === "required" || kind === "custom" ? { mode: kind } : undefined,
        loadSdk: async () => f.sdk, loadStore: async () => { calls++; return actualStore(); } });
      if (kind === "absent") {
        const result = await invoke(); assert.deepEqual(result, { status: "no_existing_memory" });
        assert.deepEqual(await readdir(f.stateRoot), []);
      } else await assert.rejects(invoke);
      assert.equal(calls, 0, kind);
      if (kind === "required" || kind === "custom") assert.equal(f.lookups.length, 0);
    } finally { await f.clean(); }
  }
  const f = await captureFixture(); const entered = gate(), release = gate();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const a = activation();
    const pending = createSessionAccess(a, { host: f.host, config: f.config, environment: target,
      loadSdk: async () => { entered.release(); await release.promise; return f.sdk; }, loadStore: async () => actualStore() });
    await entered.promise; (a as any).sessionId = "mutation"; release.release();
    const result = await pending; assert.equal(result.status, "attached"); if (result.status !== "attached") assert.fail();
    assert.equal(result.binding.locator.sessionId, "old"); await result.binding.dispose();
  } finally { release.release(); await f.clean(); }
});

for (const exists of [true, false]) test(`exact configured logical locator attaches existing physical scopes with ${exists ? "existing" : "absent"} locator`, async () => {
    const f = await captureFixture();
    try {
      const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
      if (exists) await writeFile(f.legacyStore, "{}", { mode: 0o600 });
      const baseline = await attach(f), scopes = await baseline.discoverScopes();
      assert.equal(scopes.length, 1);
      const locator = baseline.locator, databasePath = baseline.identity.databasePath;
      await baseline.dispose();
      const before = await readFile(databasePath);
      let acquisitions = 0;
      const store = actualStore();
      for (const storePath of [f.nativeStore, f.legacyStore]) {
        const result = await createSessionAccess({ ...activation(), storePath }, {
          host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
          loadStore: async () => ({ ...store, async acquire() { acquisitions++; assert.fail("attachment must not acquire"); } }),
        });
        assert.equal(result.status, "attached", `${exists ? "existing" : "absent"} locator: ${storePath}`);
        if (result.status !== "attached") assert.fail();
        try {
          assert.deepEqual(result.binding.locator, locator);
          assert.equal(result.binding.identity.nativeStoreId, f.nativeStore);
          assert.equal(result.binding.identity.databasePath, databasePath);
          assert.deepEqual(await result.binding.discoverScopes(), scopes);
        } finally { await result.binding.dispose(); }
      }
      assert.equal(acquisitions, 0);
      assert.deepEqual(await readFile(databasePath), before);
      if (exists) assert.equal(await readFile(f.legacyStore, "utf8"), "{}");
      else await assert.rejects(() => readFile(f.legacyStore), { code: "ENOENT" });
      assert.ok(f.lookups.every((lookup: any) => lookup.storePath === f.legacyStore && lookup.readConsistency === "latest"));
    } finally { await f.clean(); }
});

test("logical locator cannot bypass current identity, physical binding, inventory or storage refusal", async () => {
  for (const kind of ["session", "agent", "config", "configured-store", "missing-physical", "moved-physical", "inventory", "ambiguous-inventory", "identity", "permissions", "wrong-path", "absent-path", "logical-alias"] as const) {
    const f = await captureFixture(); let loads = 0;
    try {
      const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
      await writeFile(f.legacyStore, "{}", { mode: 0o600 });
      const a = { ...activation(), storePath: f.legacyStore };
      if (kind === "session") a.sessionId = "foreign";
      if (kind === "agent") a.agentId = "om-worker";
      if (kind === "config") f.cfg.plugins.entries["observational-memory"].config.context = { recentTokens: 123 };
      if (kind === "configured-store") f.host.resolveStorePath = () => join(f.root, "other-sessions.json");
      if (kind === "missing-physical" || kind === "moved-physical") {
        const moved = join(f.root, "moved.sqlite");
        await rename(f.nativeStore, moved);
        if (kind === "moved-physical") await symlink(moved, f.nativeStore);
      }
      if (kind === "inventory") f.setInventory([f.legacyStore]);
      if (kind === "ambiguous-inventory") f.setInventory(Array(33).fill(f.nativeStore));
      if (kind === "identity") {
        const path = join(f.stateRoot, "observational-memory", "main", "source-store-binding.json");
        const binding = JSON.parse(await readFile(path, "utf8"));
        await writeFile(path, JSON.stringify({ ...binding, agentId: "foreign" }));
      }
      if (kind === "permissions") await chmod(join(f.stateRoot, "observational-memory", "main", "om.sqlite"), 0o644);
      if (kind === "wrong-path") {
        a.storePath = join(f.root, "unrelated.sqlite");
        await writeFile(a.storePath, "unrelated", { mode: 0o600 });
        f.setInventory([f.legacyStore, f.nativeStore, a.storePath]);
      }
      if (kind === "absent-path") a.storePath = join(f.root, "missing.sqlite");
      if (kind === "logical-alias") a.storePath = `${f.root}/./sessions.json`;
      await assert.rejects(() => createSessionAccess(a, {
        host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
        loadStore: async () => { loads++; assert.fail("refusal must precede protected store effects"); },
      }), /^Error: OM_SESSION_ACCESS_REFUSED$/, kind);
      assert.equal(loads, 0, kind);
    } finally { await f.clean(); }
  }
});

test("existing generations discover without acquire; full owned scope catalog rejects fabrication and survives capture disposal", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn());
    let discovery = 0, acquisitions = 0;
    const store = actualStore();
    const access = await attach(f, { ...store, async discoverScopes(r) {
      discovery++; assert.equal(r.maxScopes, 64); assert.equal(r.maxBytes, 1024 * 1024); return store.discoverScopes(r);
    }, async acquire() { acquisitions++; assert.fail("discovery must never acquire"); } });
    assert.equal(discovery, 0); await c.dispose();
    const before = await readFile(access.identity.databasePath);
    const scopes = await access.discoverScopes(); assert.equal(scopes.length, 1); assert.equal(Object.keys(scopes[0]).length, 9);
    assert.ok(Object.isFrozen(scopes[0])); assert.deepEqual(await readFile(access.identity.databasePath), before);
    const mutable = { ...scopes[0] }; const scoped = access.forScope(mutable); mutable.lineageId = "changed";
    assert.equal(scoped.scope.lineageId, scopes[0].lineageId);
    for (const field of Object.keys(scopes[0])) assert.throws(() => access.forScope({ ...scopes[0], [field]: "foreign" }));
    const newer = await store.acquire({ databasePath: access.identity.databasePath, locator: access.locator, nativeGeneration: "another-generation" });
    assert.equal(newer.status, "ok"); if (newer.status !== "ok") assert.fail();
    assert.throws(() => access.forScope(newer.scope));
    assert.equal((await access.discoverScopes()).length, 2);
    assert.deepEqual(access.forScope(newer.scope).scope, newer.scope);
    assert.deepEqual(await scoped.readCheckpoint(), { start: "0", current: "0" });
    assert.equal(acquisitions, 0); await access.dispose();
  } finally { await f.clean(); }
});

test("private pre-read preparation returns real source and record inputs; exact stage grant has no empty-manifest escape", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const store = actualStore(), effects: string[] = [];
    const access = await attach(f, { ...store,
      async readCheckpoint(r) { effects.push("metadata"); return store.readCheckpoint(r); },
      async prepareObserver(r) { effects.push("observer"); assert.equal(r.maxBytes, 8 * 1024 * 1024); assert.equal(r.processingStart, "0"); return store.prepareObserver(r); },
      async prepareReflector(r) { effects.push("reflector"); assert.equal(r.limit, 64); assert.equal(r.maxBytes, 2 * 1024 * 1024); return store.prepareReflector(r); },
    });
    const [scope] = await access.discoverScopes(), scoped = access.forScope(scope);
    assert.equal(await scoped.prepareReflector(), null);
    const input = await scoped.prepareObserver(); assert.ok(input); assert.equal(input.messages.length, 2);
    assert.ok(effects.indexOf("metadata") < effects.indexOf("observer"));
    assert.equal(input.messages[0].rawJson, JSON.stringify(f.turn().messages[0]));
    assert.notEqual(input.messages[0].binding.source.contentDigest, input.messages[1].binding.source.contentDigest);
    const inventory = manifest(input), stage = scoped.createStagePolicy(inventory);
    // Caller changes cannot widen a captured manifest grant.
    const original = structuredClone(inventory); (inventory[0] as any).contentDigest = "mutation";
    assert.equal((await stage.guard({ action: "model_request", manifest: original }, () => "model")).status, "allowed");
    assert.equal((await stage.admitClassification({ manifest: original, proposed: { kind: "not_configured" } })).status, "allowed");
    const classified = { kind: "classified" as const, catalogId: "c", labelIds: ["l"], basis: "inherited" as const, explanation: "retain this explanation" };
    assert.notEqual((await stage.admitClassification({ manifest: original, proposed: classified })).status, "allowed");
    const labeledManifest: InputManifest = [{ ...original[0], classification: classified }];
    const labeled = scoped.createStagePolicy(labeledManifest);
    assert.notEqual((await labeled.guard({ action: "model_request", manifest: labeledManifest }, () => assert.fail("standalone labeled effect"))).status, "allowed");
    labeled.dispose();
    assert.throws(() => scoped.createStagePolicy([{ ...original[0], scope: { ...original[0].scope, sessionId: "foreign" } }]));
    const orientedManifest: InputManifest = [...original, { ...original[0], kind: "orientation", id: "trusted-orientation", contentDigest: "orientation-digest" }];
    const oriented = scoped.createStagePolicy(orientedManifest);
    assert.equal((await oriented.guard({ action: "model_request", manifest: orientedManifest }, () => true)).status, "allowed");
    assert.notEqual((await oriented.guard({ action: "commit", manifest: original }, () => assert.fail("orientation omitted"))).status, "allowed");
    oriented.dispose();
    for (const action of ["source_access", "record_access", "search_rank", "embedding_request"] as const) {
      const request = action === "embedding_request" ? prepareEmbedding({ protocol: "openai-compatible", provider: "synthetic", baseUrl: "http://127.0.0.1/v1", model: "fixture", profileVersion: "space-1", dimensions: 2, auth: "host-api-key" },
        [{ ...original[0], kind: "observation" }], ["verified text"], "documents").request : { action, manifest: original };
      assert.notEqual((await stage.guard(request, () => assert.fail("forbidden effect"))).status, "allowed");
    }
    for (const action of ["model_request", "commit"] as const) for (const bad of [[], original.slice(1), [{ ...original[0], contentDigest: "wrong" }]]) {
      assert.notEqual((await stage.guard({ action, manifest: bad }, () => assert.fail("wrong manifest effect"))).status, "allowed");
    }
    assert.notEqual((await stage.expose({ use: "recall", manifest: original, proposed: { kind: "not_configured" }, contentDigest: "digest" }, () => assert.fail())).status, "allowed");
    const approved = await stage.resolveStorage(); assert.equal(approved.status, "allowed");
    if (approved.status === "allowed") assert.equal(approved.value.databasePath, access.identity.databasePath);
    const committed = await stage.guard({ action: "commit", manifest: original }, () => store.commitObserver({ databasePath: access.identity.databasePath, scope, input, batchId: "fixture-observer", records: [observation(input)] }));
    assert.equal(committed.status, "allowed"); if (committed.status !== "allowed") assert.fail(); assert.equal(committed.value.status, "ok");
    const reflector = await scoped.prepareReflector(); assert.ok(reflector); assert.equal(reflector.observations.length, 1);
    assert.equal(reflector.observations[0].record.id, "observation");
    const reflectionPolicy = scoped.createStagePolicy(manifest(reflector));
    assert.equal((await reflectionPolicy.guard({ action: "model_request", manifest: manifest(reflector) }, () => true)).status, "allowed");
    stage.dispose(); reflectionPolicy.dispose(); await access.dispose();
  } finally { await f.clean(); }
});

test("empty stage policy grants only its exact inventory, never protected reads or exposure", async () => {
  const f = await captureFixture(); let access: SessionAccess | undefined;
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    access = await attach(f);
    const scoped = access.forScope((await access.discoverScopes())[0]);
    const input = await scoped.prepareObserver(); assert.ok(input);
    const nonempty = manifest(input), stage = scoped.createStagePolicy([]);
    let effects = 0;
    assert.equal((await stage.guard({ action: "model_request", manifest: [] }, () => { effects++; return "empty model"; })).status,"allowed");
    assert.equal(effects,1);
    for (const action of ["source_access","record_access","search_rank"] as const) {
      assert.notEqual((await stage.guard({ action,manifest: [] }, () => { effects++; })).status,"allowed");
    }
    assert.notEqual((await stage.guard({ action: "model_request",manifest: nonempty }, () => { effects++; })).status,"allowed");
    for (const use of ["recall","projection"] as const) for (const inventory of [[],nonempty]) {
      assert.notEqual((await stage.expose({ use,manifest: inventory,proposed: { kind: "not_configured" },contentDigest: "digest" }, () => { effects++; })).status,"allowed");
    }
    await assert.rejects(() => scoped.exposeRecall([],"digest",() => { effects++; }),/OM_SESSION_ACCESS_REFUSED/);
    assert.equal(effects,1);
    f.cfg.plugins.entries["observational-memory"].enabled = false;
    assert.notEqual((await stage.guard({ action: "model_request",manifest: [] }, () => { effects++; })).status,"allowed");
    assert.equal(effects,1); stage.dispose();
  } finally { await access?.dispose(); await f.clean(); }
});

test("private orientation uses protected exact bodies and old prepared windows survive reset", async () => {
  const f=await captureFixture();
  try {
    const c=f.consumer();await c.commitTurn(f.turn());await c.dispose();
    const store=actualStore();let reads=0,bodies=0,metadata=0,tooLarge=false;
    const access=await attach(f,{...store,
      async readCheckpoint(r){metadata++;return store.readCheckpoint(r);},
      async readActiveMemorySnapshot(r){reads++;assert.ok(metadata>0);return tooLarge?{wireVersion:3,status:"error",code:"TOO_LARGE"}:store.readActiveMemorySnapshot(r);},
      async readRecordBound(r){bodies++;assert.ok(metadata>0);assert.equal(r.maxBytes,2097152);return store.readRecordBound(r);},
      async readWindowMemory(){assert.fail("no bulk orientation hydration");},
      async readSourceBound(){assert.fail("no source hydration");},
    });
    const scope=(await access.discoverScopes())[0],scoped=access.forScope(scope);
    assert.deepEqual(await scoped.readOrientation("0"),[]);
    const input=await scoped.prepareObserver();assert.ok(input);
    assert.equal((await store.commitObserver({databasePath:access.identity.databasePath,scope,input,batchId:"orientation",records:[observation(input)]})).status,"ok");
    const orientation=await scoped.readOrientation(input.processingStart);
    assert.equal(orientation.length,1);assert.equal(orientation[0].id,"observation");assert.equal(orientation[0].text,observation(input).text);
    assert.equal(orientation[0].recordKind,"observation");assert.equal(orientation[0].classification.kind,"not_configured");assert.ok(Object.isFrozen(orientation));assert.ok(Object.isFrozen(orientation[0]));
    await store.resetLocator({databasePath:access.identity.databasePath,locator:access.locator});
    assert.deepEqual(await scoped.readOrientation(input.processingStart),orientation);
    assert.deepEqual(await scoped.readOrientation((await scoped.readCheckpoint()).start),[]);
    assert.equal(bodies,2,"only retained-window records are hydrated");
    // The operation returns only data, never its empty-manifest PolicyBoundary.
    assert.equal("guard" in orientation,false);assert.equal("guard" in scoped,false);
    const before=reads,beforeMetadata=metadata;
    for(const bad of [0,"01","-1","9223372036854775808"])await assert.rejects(()=>scoped.readOrientation(bad as any));
    assert.equal(reads,before);assert.equal(metadata,beforeMetadata);
    tooLarge=true;await assert.rejects(()=>scoped.readOrientation("0"),/^Error: OM_MEMORY_ACCOUNTING_TOO_LARGE$/);assert.equal(reads,before+1);assert.equal(bodies,2);
    tooLarge=false;f.cfg.plugins.entries["observational-memory"].enabled=false;
    await assert.rejects(()=>scoped.readOrientation("0"));assert.equal(reads,before+1);
    await access.dispose();
  }finally{await f.clean();}
});

test("orientation authority invalidation during metadata admission prevents the body read",async()=>{
 const f=await captureFixture(),issued=gate(),release=gate();
 try{
  const c=f.consumer();await c.commitTurn(f.turn());await c.dispose();let snapshots=0,bodies=0;const store=actualStore();
  const access=await attach(f,{...store,
    async readCheckpoint(r){const reply=await store.readCheckpoint(r);issued.release();await release.promise;return reply;},
    async readActiveMemorySnapshot(r){snapshots++;return store.readActiveMemorySnapshot(r);},
    async readRecordBound(r){bodies++;return store.readRecordBound(r);},
  });
  const scoped=access.forScope((await access.discoverScopes())[0]);
  const pending=scoped.readOrientation("0"),rejected=assert.rejects(pending);
  await issued.promise;f.cfg.plugins.entries["observational-memory"].enabled=false;release.release();await rejected;
  assert.equal(snapshots,0);assert.equal(bodies,0);await access.dispose();
 }finally{release.release();await f.clean();}
});

test("orientation invalidation withholds an issued exact-body result and disposal joins it", async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); let access: SessionAccess | undefined;
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const store = actualStore(); let bodies = 0;
    access = await attach(f, { ...store, async readRecordBound(r) {
      bodies++; const reply = await store.readRecordBound(r); issued.release(); await release.promise; return reply;
    } });
    const scope = (await access.discoverScopes())[0], scoped = access.forScope(scope), input = await scoped.prepareObserver(); assert.ok(input);
    assert.equal((await store.commitObserver({ databasePath: access.identity.databasePath, scope, input,
      batchId: "orientation", records: [observation(input)] })).status, "ok");
    const pending = scoped.readOrientation("0"), rejected = assert.rejects(pending, /^Error: OM_SESSION_ACCESS_REFUSED$/);
    await issued.promise; f.controller.abort();
    let disposed = false; const disposing = access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    assert.throws(() => scoped.readOrientation("0"), /^Error: OM_SESSION_ACCESS_REFUSED$/);
    release.release(); await rejected; await disposing;
    assert.equal(disposed, true); assert.equal(bodies, 1);
  } finally { release.release(); await access?.dispose(); await f.clean(); }
});

test("config/storage invalidation and retirement refuse before protected body effects", async () => {
  for (const kind of ["disable", "storage", "retire"] as const) {
    const f = await captureFixture();
    try {
      const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
      let reads = 0; const store = actualStore();
      const access = await attach(f, { ...store,
        async prepareObserver(r) { reads++; return store.prepareObserver(r); },
        async readActiveMemorySnapshot(r) { reads++; return store.readActiveMemorySnapshot(r); },
        async readRecordBound(r) { reads++; return store.readRecordBound(r); },
      });
      const [scope] = await access.discoverScopes(), scoped = access.forScope(scope);
      if (kind === "disable") f.cfg.plugins.entries["observational-memory"].enabled = false;
      if (kind === "storage") await chmod(join(f.stateRoot, "observational-memory", "main", "source-store-binding.json"), 0o644);
      if (kind === "retire") {
        assert.equal((await store.retireLocator({ databasePath: access.identity.databasePath, locator: access.locator })).status, "ok");
        await assert.rejects(() => access.discoverScopes());
        assert.throws(() => scoped.prepareObserver());
      } else await assert.rejects(() => scoped.prepareObserver());
      assert.throws(() => scoped.readOrientation("0"));
      assert.equal(reads, 0);
      assert.equal(access.signal.aborted, true); await access.dispose();
    } finally { await f.clean(); }
  }
});

test("disable during awaited metadata admission prevents the following body effect", async () => {
  const f = await captureFixture(), issued = gate(), release = gate();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const store = actualStore(); let bodies = 0;
    const access = await attach(f, { ...store,
      async readCheckpoint(r) { const result = await store.readCheckpoint(r); issued.release(); await release.promise; return result; },
      async prepareObserver(r) { bodies++; return store.prepareObserver(r); },
    });
    const scoped = access.forScope((await access.discoverScopes())[0]);
    const pending = scoped.prepareObserver(), rejected = assert.rejects(pending);
    await issued.promise; f.cfg.plugins.entries["observational-memory"].enabled = false; release.release();
    await rejected; assert.equal(bodies, 0); assert.equal(access.signal.aborted, true); await access.dispose();
  } finally { release.release(); await f.clean(); }
});

test("close immediately fences and signals stages but disposal supervises issued local effects", async () => {
  const f = await captureFixture(), issued = gate(), release = gate();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const access = await attach(f), [scope] = await access.discoverScopes(), scoped = access.forScope(scope);
    const input = await scoped.prepareObserver(); assert.ok(input);
    const policy = scoped.createStagePolicy(manifest(input));
    const effect = policy.guard({ action: "commit", manifest: manifest(input) }, async () => {
      // Issue the actual native mutation before closure. Delay only its delivery
      // to the guard; a callback entered before close is not itself SQL issuance.
      const saved = actualStore().commitObserver({ databasePath: access.identity.databasePath, scope, input, batchId: "issued", records: [] });
      issued.release(); await release.promise;
      return saved;
    });
    await issued.promise;
    const disposing = access.dispose(); assert.equal(access.signal.aborted, true);
    assert.throws(() => access.forScope(scope)); assert.throws(() => scoped.prepareObserver());
    let settled = false; void disposing.then(() => { settled = true; }); await Promise.resolve(); assert.equal(settled, false);
    release.release(); assert.notEqual((await effect).status, "allowed"); await disposing;
    // Refused post-effect result is not rollback: the actual issued mutation settled.
    const checkpoint = await actualStore().readCheckpoint({ databasePath: access.identity.databasePath, scope });
    assert.equal(checkpoint.status, "ok"); if (checkpoint.status !== "ok") assert.fail(); assert.equal(checkpoint.result.current, input.capturedRevision);
  } finally { release.release(); await f.clean(); }
});

test("host abort fences an in-flight preparation and disposal waits the real store read", async () => {
  const f = await captureFixture(), issued = gate(), release = gate();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const store = actualStore();
    const access = await attach(f, { ...store, async prepareObserver(r) { issued.release(); await release.promise; return store.prepareObserver(r); } });
    const scoped = access.forScope((await access.discoverScopes())[0]);
    const pending = scoped.prepareObserver(), rejected = assert.rejects(pending);
    await issued.promise; f.controller.abort(); assert.equal(access.signal.aborted, true);
    let settled = false; const disposing = access.dispose().then(() => { settled = true; });
    await Promise.resolve(); assert.equal(settled, false); release.release(); await rejected; await disposing;
  } finally { release.release(); await f.clean(); }
});

test("exact read policy denies restrictive record bodies before hydration and never grants commit/model access", async () => {
  const f = await captureFixture();
  try {
    const consumer = f.consumer(); await consumer.commitTurn(f.turn()); await consumer.dispose();
    const store = actualStore(); let bodies = 0;
    const access = await attach(f, { ...store, async readRecordBound(request) { bodies++; return store.readRecordBound(request); } });
    try {
      const scope = (await access.discoverScopes())[0], scoped = access.forScope(scope), input = await scoped.prepareObserver(); assert.ok(input);
      const classification = { kind: "classified" as const, catalogId: "restricted", labelIds: ["private"], basis: "inherited" as const, explanation: null };
      const original = observation(input), record = { ...original, metadata: { ...original.metadata, proposedClassification: classification, admittedClassification: classification } };
      assert.equal((await store.commitObserver({ databasePath: access.identity.databasePath, scope, input, batchId: "restricted", records: [record] })).status, "ok");
      const lookup = await scoped.readRecordHeader(record.id, null); assert.equal(lookup.status, "ok"); if (lookup.status !== "ok" || !lookup.result.header) assert.fail();
      assert.equal(lookup.result.header.admittedClassification.kind, "classified");
      await assert.rejects(() => scoped.readRecordBound(lookup.result.header!, lookup.result.upperRevision), /^Error: OM_RECALL_DENIED$/);
      await assert.rejects(() => scoped.readOrientation(input.processingStart), /^Error: OM_RECALL_DENIED$/);
      assert.equal(bodies, 0);
      const inventory: InputManifest = [{ kind: "read", id: record.id, scope: { ...scope, nativeGeneration: scope.nativeGeneration ?? undefined }, contentDigest: lookup.result.header.payloadDigest, classification }];
      await assert.rejects(() => scoped.exposeRecall(inventory, "digest", () => assert.fail("restricted exposure")), /^Error: OM_RECALL_DENIED$/);
      assert.equal("guard" in scoped, false, "operation-specific reads expose no generic effect permission");
    } finally { await access.dispose(); }
  } finally { await f.clean(); }
});

test("best-effort reset does not cancel archive access or old prepared result, and next prepare sees the new window", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn());
    const access = await attach(f), [scope] = await access.discoverScopes(), scoped = access.forScope(scope);
    const old = await scoped.prepareObserver(); assert.ok(old); const policy = scoped.createStagePolicy(manifest(old));
    // A changed latest native incarnation is not archive revocation after attachment.
    f.setSession("replacement");
    await c.sessionEnd({ reason: "reset", sessionKey: "agent:main:main", sessionId: "old" }, activation());
    assert.equal(access.signal.aborted, false); assert.deepEqual(await scoped.readCheckpoint(), { start: "1", current: "1" });
    assert.equal(await scoped.prepareObserver(), null);
    const committed = await policy.guard({ action: "commit", manifest: manifest(old) }, () => actualStore().commitObserver({ databasePath: access.identity.databasePath, scope, input: old, batchId: "old-window", records: [observation(old)] }));
    assert.equal(committed.status, "allowed"); if (committed.status !== "allowed") assert.fail(); assert.equal(committed.value.status, "ok");
    assert.deepEqual(await scoped.readCheckpoint(), { start: "1", current: "1" });
    assert.equal(await scoped.prepareReflector(), null, "old-window record remains archived, not active reflection work");
    const record = await actualStore().readRecordPosition({ databasePath: access.identity.databasePath, scope, recordId: "observation" });
    assert.equal(record.status, "ok"); if (record.status !== "ok") assert.fail(); assert.equal(record.result?.processingStart, "0");
    policy.dispose(); await access.dispose(); await c.dispose();
  } finally { await f.clean(); }
});
