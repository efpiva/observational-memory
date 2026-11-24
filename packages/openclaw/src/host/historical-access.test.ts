import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import type { HistoricalDescriptor, HistoricalInputEntry, HistoricalObserverInput, HistoricalReflectorInput, MemoryRecord, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { InputManifest, PolicyBoundary } from "@efpiva/observational-memory/policy/types";
import { policyScope, scope as recordingScope } from "@efpiva/observational-memory/recording-wire";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { prepareEmbedding } from "./embeddings.ts";
import { actualStore, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { createHistoricalScopeAccess } from "./historical-access.ts";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { fileURLToPath } from "node:url";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccess } from "./session-access.ts";
import { DatabaseSync } from "../../../core/src/test-fixtures/sqlite-subprocess.ts";
const BYTES = 2 * 1024 * 1024;
const nc = { kind: "not_configured" } as const;
const hash = (s: string) => createHash("sha256").update(s).digest("hex");
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
type Fixture = Awaited<ReturnType<typeof captureFixture>>;
async function attach(f: Fixture, store = actualStore(), extra = {}): Promise<SessionAccess> {
  const a = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
    host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store, ...extra });
  assert.equal(a.status, "attached"); if (a.status !== "attached") assert.fail(); return a.binding;
}
async function fixture(count = 2, wrap: (store: RuntimeStore) => RuntimeStore = s => s, sourceFormat = "openclaw-2026.11.5/session-v3", lastContent?: string) {
  const f = await captureFixture(); const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
  const store = actualStore(), access = await attach(f, wrap(store)), scope = (await access.discoverScopes())[0];
  const entries: HistoricalInputEntry[] = Array.from({ length: count }, (_, i) => ({
    rawJson: JSON.stringify({ type: "message", id: `native-${i}`, parentId: null, message: { role: "user", content: i === count - 1 && lastContent !== undefined ? lastContent : `historical ${i}` } }),
    native: { entryId: `native-${i}`, parentEntryId: null, timestamp: { kind: "unknown" } },
  }));
  const descriptor: HistoricalDescriptor = { scope, importId: "history", sourceFormat, snapshotDigest: hash(entries.map(e => e.rawJson + "\n").join("")), expectedEventCount: String(count), expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
  const request = { databasePath: access.identity.databasePath, scope, descriptor };
  ok(await store.beginHistoricalImport(request));
  for (let i = 0; i < entries.length; i += 16) ok(await store.appendHistoricalEntries({ ...request, startOrdinal: String(i), entries: entries.slice(i, i + 16) }));
  ok(await store.sealHistoricalImport(request));
  return { ...f, store, access, scope, descriptor, request, entries, historical: access.forScope(scope).forHistoricalImport(descriptor),
    async clean() { await access.dispose(); await f.clean(); } };
}
function manifest(input: HistoricalObserverInput | HistoricalReflectorInput): InputManifest {
  const scope = policyScope(recordingScope({ ...input.descriptor.scope, nativeGeneration: input.descriptor.scope.nativeGeneration ?? undefined }, false));
  return "entries" in input ? input.entries.map(e => ({ kind: "source", id: e.source.entryId, scope, contentDigest: e.source.contentDigest, classification: nc }))
    : input.observations.map(o => ({ kind: "observation", id: o.header.id, scope, contentDigest: o.header.payloadDigest, classification: o.record.metadata.admittedClassification }));
}
function observed(id: string, input: HistoricalObserverInput, text = "historical statement"): MemoryRecord {
  return { id, text, metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: nc, admittedClassification: nc, policyRevision: null, explanation: null },
    derivation: { kind: "observation", sources: [input.entries[0].source] } };
}
async function commit(f: Awaited<ReturnType<typeof fixture>>, input: HistoricalObserverInput, records: readonly MemoryRecord[] = []) {
  return ok(await f.store.commitHistoricalObserver({ databasePath: f.request.databasePath, scope: f.scope, batchId: `batch-${input.expectedStageRevision}`, input,
    dispositions: input.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })), records }));
}

async function partial(f: Awaited<ReturnType<typeof fixture>>) {
  for (let i = 0; i < 4; i++) {
    const input = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 1, maxBytes: BYTES })); assert.ok(input);
    await commit(f, input, [observed(`whole-${i}`, input)]);
  }
  const entry = ok(await f.store.readSealedHistoricalEntries({ ...f.request, startOrdinal: "4", limit: 1, maxBytes: BYTES })).entries[0];
  const binding = loadNativeBinding(fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url)));
  const pure = { scope: f.scope, descriptor: f.descriptor, entry, selection: { sourceId: entry.source.entryId, capturedJson: entry.rawJson, objectPaths: [[], ["message"]], valuePaths: [["message", "content"]], excludedPaths: [["type"], ["id"], ["parentId"], ["message", "role"]] }, selectionProfile: "openclaw-2026.11.5/historical-event-v1" as const, contextPaths: [] };
  const result = await binding.planHistoricalFragments(pure); assert.equal(result.status, "ok", JSON.stringify(result)); if (result.status !== "ok") assert.fail();
  const plan = result.result; assert.equal(plan.fragments.length, 3);
  async function save(i: number) {
    const reference = { ...entry.source, entryId: plan.fragments[i].fragmentId, contentDigest: plan.fragments[i].bodyDigest };
    const record: MemoryRecord = { id: `fragment-${i}`, text: "partial statement", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: nc, admittedClassification: nc, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: [reference] } };
    ok(await f.store.commitHistoricalObserverFragment({ databasePath: f.request.databasePath, scope: f.scope, batchId: `fragment-${i}`, input: { descriptor: f.descriptor, expectedStageRevision: String(4 + i), entry, plan, fragmentIndex: String(i) }, records: [record] }));
  }
  await save(0); await save(1); return () => save(2);
}

test("partial Observer refuses before any source metadata/body read, and Reflector excludes incomplete records before hydration", async () => {
  const bodies: string[] = []; let sourceReads = 0;
  const f = await fixture(5, store => ({ ...store,
    async readHistoricalSourceHeaders() { sourceReads++; assert.fail("partial Observer source headers"); },
    async readHistoricalEntriesBound() { sourceReads++; assert.fail("partial Observer source body"); },
    async readHistoricalRecordBody(r) { bodies.push(r.header.id); assert.ok(!r.header.id.startsWith("fragment")); return store.readHistoricalRecordBody(r); },
  }), "openclaw-2026.11.5/session-v3", "x".repeat(135000));
  try {
    const complete = await partial(f);
    await assert.rejects(() => f.historical.prepareObserver()); assert.equal(sourceReads, 0);
    const reflected = await f.historical.prepareReflector(); assert.ok(reflected); assert.equal(reflected.upperObserverRevision, "6"); assert.equal(reflected.limit, 4); assert.deepEqual(bodies, ["whole-0", "whole-1", "whole-2", "whole-3"]);
    const cut = ok(await f.store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 1 })).cut;
    const commitResult = ok(await f.store.commitHistoricalReflector({ databasePath: f.request.databasePath, scope: f.scope, batchId: "reflect-prefix", input: reflected, records: [] })); assert.equal(commitResult.cursor.stage, "reflector");
    bodies.length = 0; assert.equal(await f.historical.prepareReflector(), null); assert.deepEqual(bodies, [], "only ineligible headers means no body hydration");
    await complete();
    assert.equal(ok(await f.store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut, after: null, limit: 64 })).eligibleObserverRevision, "4");
  } finally { await f.clean(); }
});

test("old C6 retains E4 after completion7; captured preparation stays finite while fresh preparation admits completed fragments", async () => {
  const bodies: string[] = []; let move: (() => Promise<void>) | undefined;
  const f = await fixture(5, store => ({ ...store,
    async readHistoricalRecordHeaders(r) { const result = await store.readHistoricalRecordHeaders(r); if (r.cut === null && move) { const complete = move; move = undefined; await complete(); } return result; },
    async readHistoricalRecordBody(r) { bodies.push(r.header.id); return store.readHistoricalRecordBody(r); },
  }), "openclaw-2026.11.5/session-v3", "x".repeat(135000));
  try {
    move = await partial(f);
    const old = await f.historical.prepareReflector(); assert.ok(old); assert.equal(old.upperObserverRevision, "6"); assert.equal(old.limit, 4); assert.ok(bodies.every(id => id.startsWith("whole")));
    bodies.length = 0;
    const fresh = await f.historical.prepareReflector(); assert.ok(fresh); assert.equal(fresh.upperObserverRevision, "7"); assert.equal(fresh.limit, 7); assert.deepEqual(bodies.slice(4), ["fragment-0", "fragment-1", "fragment-2"]);
    assert.equal(old.limit, 4); assert.equal(old.upperObserverRevision, "6");
  } finally { await f.clean(); }
});

test("same-cut eligibility mismatch refuses before every body read", async () => {
  let bodies = 0;
  const f = await fixture(1, store => ({ ...store,
    async readHistoricalRecordHeaders(r) { const result = await store.readHistoricalRecordHeaders(r); return r.cut !== null && result.status === "ok" ? { ...result, result: { ...result.result, eligibleObserverRevision: "0" } } : result; },
    async readHistoricalRecordBody(r) { bodies++; return store.readHistoricalRecordBody(r); },
  }));
  try {
    const input = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 1, maxBytes: BYTES })); assert.ok(input); await commit(f, input, [observed("eligible", input)]);
    await assert.rejects(() => f.historical.prepareReflector()); assert.equal(bodies, 0);
  } finally { await f.clean(); }
});

test("descriptor is captured canonically; exact historical stage inventory is distinct from container/body grants", async () => {
  const f = await fixture();
  try {
    const mutable = structuredClone(f.descriptor), historical = f.access.forScope(f.scope).forHistoricalImport(mutable);
    (mutable as any).importId = "changed"; mutable.scope.agentId = "foreign";
    assert.deepEqual(historical.descriptor, f.descriptor); assert.ok(Object.isFrozen(historical)); assert.ok(Object.isFrozen(historical.descriptor.scope));
    assert.throws(() => historical.createStagePolicy([]));
    const input = await historical.prepareObserver(); assert.ok(input); assert.equal(input.limit, 2); assert.equal(input.maxBytes, BYTES);
    const inventory = manifest(input), original = structuredClone(inventory), policy = historical.createStagePolicy(inventory);
    (inventory[0] as any).contentDigest = "changed";
    for (const action of ["model_request", "commit"] as const) assert.equal((await policy.guard({ action, manifest: original }, () => action)).status, "allowed");
    assert.equal((await policy.admitClassification({ manifest: original, proposed: nc })).status, "allowed");
    assert.equal((await policy.resolveStorage()).status, "allowed");
    for (const action of ["source_access", "record_access", "search_rank"] as const) assert.notEqual((await policy.guard({ action, manifest: original }, () => assert.fail("forbidden effect"))).status, "allowed");
    const embedding = prepareEmbedding({ protocol: "openai-compatible", provider: "synthetic", baseUrl: "http://127.0.0.1/v1", model: "fixture", profileVersion: "space-1", dimensions: 2, auth: "host-api-key" },
      [{ ...original[0], kind: "observation" }], ["verified historical text"], "documents").request;
    assert.notEqual((await policy.guard(embedding, () => assert.fail("embedding effect"))).status, "allowed");
    for (const bad of [[], original.slice(1), [{ ...original[0], contentDigest: "wrong" }]]) {
      assert.notEqual((await policy.guard({ action: "model_request", manifest: bad }, () => assert.fail())).status, "allowed");
      assert.throws(() => historical.createStagePolicy(bad));
    }
    for (const use of ["recall", "projection"] as const) assert.notEqual((await policy.expose({ use, manifest: original, proposed: nc, contentDigest: "digest" }, () => assert.fail())).status, "allowed");
    assert.notEqual((await policy.admitClassification({ manifest: original, proposed: { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "unknown" } })).status, "allowed");
    policy.dispose();
    const db = new DatabaseSync(f.request.databasePath); db.exec("UPDATE historical_imports SET sealed=0"); db.close();
    const held = historical.createStagePolicy(original);
    assert.notEqual((await held.guard({ action: "model_request", manifest: original }, () => assert.fail("unsealed model"))).status, "allowed");
    assert.notEqual((await held.resolveStorage()).status, "allowed"); held.dispose();
  } finally { await f.clean(); }
});

test("retained format keeps container then exact event and record permissions before protected addon reads", async () => {
  const f = await fixture(2, s => s, "openclaw-2026.11.5/retained-events-v1");
  try {
    const bound = manifest((await f.historical.prepareObserver())!)[0].scope, permissions: string[] = [], bodies: string[] = [];
    const containerDigest = hash(`om-historical-container-v1\0${JSON.stringify(f.historical.descriptor)}`);
    let deniedId: string | undefined;
    const store: RuntimeStore = { ...f.store,
      async readHistoricalSourceHeaders(r) { assert.ok(permissions.includes("source_access:historical-import:history")); return f.store.readHistoricalSourceHeaders(r); },
      async readHistoricalEntriesBound(r) { for (const h of r.headers) assert.ok(permissions.includes(`source_access:${h.source.entryId}`)); bodies.push("events"); return f.store.readHistoricalEntriesBound(r); },
      async readHistoricalRecordBody(r) { assert.ok(permissions.includes(`record_access:${r.header.id}`)); bodies.push(r.header.id); return f.store.readHistoricalRecordBody(r); },
      async prepareHistoricalObserver() { assert.fail("must not follow progress to bodies"); },
      async prepareHistoricalReflector() { assert.fail("must not use body lookahead prepare"); },
    };
    // Observe the helper's existing PolicyBoundary contract without adding a production test/policy API.
    const historical = createHistoricalScopeAccess(f.descriptor, { scope: f.scope, bound, databasePath: f.request.databasePath, store,
      live() { assert.equal(f.access.signal.aborted, false); }, current: async () => { await f.access.forScope(f.scope).readCheckpoint(); },
      supervise: operation => operation(), manifest: input => Object.freeze(structuredClone(input)),
      boundary(mode, inventory, check): PolicyBoundary {
        const context = { scope: bound, policyRevision: "fixture", classificationMode: "not_configured" as const, trustedCaller: "fixture" };
        const made = createPolicyBoundary(bound, { apiVersion: 3, async resolvePolicyContext() { await check(); return context; },
          async authorizeAccess({ request }: any) {
            await check();
            const allowed = JSON.stringify(request.manifest) === JSON.stringify(inventory) && !inventory.some(m => m.id === deniedId);
            if (mode !== "historical_stage") {
              assert.equal(inventory[0].id, "historical-import:history"); assert.equal(inventory[0].contentDigest, containerDigest); assert.equal(inventory[0].kind, "read");
            } else assert.ok(inventory.every(m => m.kind !== "read"));
            if (allowed) permissions.push(...inventory.map(m => `${request.action}:${m.id}`));
            return { status: allowed ? "allowed" : "denied" };
          }, attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} });
        assert.equal(made.status, "allowed"); if (made.status !== "allowed") assert.fail(); return made.value;
      },
    });
    deniedId = "historical-import:history";
    await assert.rejects(() => historical.prepareObserver()); assert.deepEqual(bodies, []);
    deniedId = undefined;
    const header = ok(await f.store.readHistoricalSourceHeaders({ ...f.request, startOrdinal: "0", limit: 16, maxBytes: BYTES })).headers[0];
    deniedId = header.source.entryId;
    await assert.rejects(() => historical.prepareObserver()); assert.deepEqual(bodies, []);
    deniedId = undefined;
    const input = await historical.prepareObserver(); assert.ok(input); assert.deepEqual(bodies, ["events"]);
    await commit(f, input, [observed("o", input)]);
    deniedId = "o"; await assert.rejects(() => historical.prepareReflector()); assert.deepEqual(bodies, ["events"]);
    deniedId = undefined;
    const reflected = await historical.prepareReflector(); assert.ok(reflected); assert.deepEqual(bodies, ["events", "o"]);
    const stage = historical.createStagePolicy(manifest(reflected));
    assert.equal((await stage.guard({ action: "model_request", manifest: manifest(reflected) }, () => true)).status, "allowed"); stage.dispose();
  } finally { await f.clean(); }
});

test("Observer retains authorized range and captured revision even if durable progress moves before body read", async () => {
  let move!: () => Promise<void>, calls = 0;
  const f = await fixture(17, store => ({ ...store,
    async prepareHistoricalObserver() { assert.fail("progress-following preparation"); },
    async readHistoricalEntriesBound(r) { calls++; await move(); return store.readHistoricalEntriesBound(r); },
  }));
  try {
    const baseline = ok(await f.store.readProjectionState({ databasePath: f.request.databasePath, scope: f.scope }));
    const original = (await f.store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: BYTES })); const savedInput = ok(original); assert.ok(savedInput);
    move = async () => { await commit(f, savedInput); };
    const prepared = await f.historical.prepareObserver(); assert.ok(prepared); assert.equal(calls, 1);
    assert.equal(prepared.expectedStageRevision, "0"); assert.equal(prepared.startOrdinal, "0"); assert.equal(prepared.endOrdinal, "16"); assert.equal(prepared.limit, 16);
    move = async () => {};
    const tail = await f.historical.prepareObserver(); assert.ok(tail); assert.equal(tail.startOrdinal, "16"); assert.equal(tail.expectedStageRevision, "1"); assert.equal(tail.limit, 1);
    await commit(f, tail); assert.equal(await f.historical.prepareObserver(), null);
    assert.deepEqual(ok(await f.store.readProjectionState({ databasePath: f.request.databasePath, scope: f.scope })), baseline);
    const ordinary = await f.access.forScope(f.scope).prepareObserver(); assert.ok(ordinary); assert.equal(ordinary.messages.length, 2);
    assert.equal(ok(await f.store.readSourceBinding({ databasePath: f.request.databasePath, scope: f.scope, sourceId: prepared.entries[0].source.entryId })), null);
  } finally { await f.clean(); }
});

test("descriptor, scope, sealed status and metadata/header/cut mismatches refuse before bodies", async () => {
  for (const sourceFormat of ["openclaw-2026.11.5/session-v3", "openclaw-2026.11.5/retained-events-v1"]) for (const kind of ["unsealed", "status-descriptor", "status-format", "status-scope", "event-header", "record-cut", "record-header"] as const) {
    let bodies = 0;
    const f = await fixture(2, store => ({ ...store,
      async readHistoricalImportStatus(r) {
        const result = await store.readHistoricalImportStatus(r); if (result.status !== "ok" || !result.result) return result;
        if (kind === "unsealed") return { ...result, result: { ...result.result, sealed: false } };
        if (kind === "status-descriptor") return { ...result, result: { ...result.result, descriptor: { ...result.result.descriptor, snapshotDigest: "b".repeat(64) } } };
        if (kind === "status-format") return { ...result, result: { ...result.result, descriptor: { ...result.result.descriptor, sourceFormat: sourceFormat === "openclaw-2026.11.5/session-v3" ? "openclaw-2026.11.5/retained-events-v1" : "openclaw-2026.11.5/session-v3" } } };
        if (kind === "status-scope") return { ...result, scope: { ...result.scope, agentId: "foreign" } };
        return result;
      },
      async readHistoricalSourceHeaders(r) { const result = await store.readHistoricalSourceHeaders(r); if (kind === "event-header" && result.status === "ok") return { ...result, result: { ...result.result, nextOrdinal: "0" } }; return result; },
      async readHistoricalRecordHeaders(r) { const result = await store.readHistoricalRecordHeaders(r); if (result.status !== "ok") return result;
        if (kind === "record-cut" && r.cut) return { ...result, result: { ...result.result, cut: { ...result.result.cut, observerRevision: "2" } } };
        if (kind === "record-header" && r.cut && result.result.headers.length) return { ...result, result: { ...result.result, headers: [{ ...result.result.headers[0], reflected: true }] } };
        return result; },
      async readHistoricalEntriesBound(r) { bodies++; return store.readHistoricalEntriesBound(r); },
      async readHistoricalRecordBody(r) { bodies++; return store.readHistoricalRecordBody(r); },
    }), sourceFormat);
    try {
      for (const field of Object.keys(f.scope)) assert.throws(() => f.access.forScope(f.scope).forHistoricalImport({ ...f.descriptor, scope: { ...f.scope, [field]: "foreign" } }));
      for (const format of ["custom", "openclaw-2026.11.5/session-v4", "openclaw-2026.11.5/retained-events-v2"]) assert.throws(() => f.access.forScope(f.scope).forHistoricalImport({ ...f.descriptor, sourceFormat: format }));
      if (kind.startsWith("record")) {
        const input = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: BYTES })); assert.ok(input); await commit(f, input, [observed("o", input)]);
        await assert.rejects(() => f.historical.prepareReflector());
      } else await assert.rejects(() => f.historical.prepareObserver());
      assert.equal(bodies, 0, kind);
    } finally { await f.clean(); }
  }
});

test("actor/projection and required/custom policy cannot obtain background historical body authority", async () => {
  const f = await fixture();
  try {
    for (const mode of ["actor", "projection"] as const) {
      const access = await attach(f, f.store, mode === "actor" ? { assertActorInvocationCurrent: () => {} } : { assertProjectionInvocationCurrent: () => {} });
      try {
        const [scope] = await access.discoverScopes();
        if (mode === "actor") assert.throws(() => access.forScope(scope).forHistoricalImport(f.descriptor));
        else { assert.throws(() => access.forScope(scope)); assert.equal("forHistoricalImport" in access.forProjectionScope!(scope), false); }
      } finally { await access.dispose(); }
    }
    for (const mode of ["required", "custom"] as const) {
      let loads = 0;
      await assert.rejects(() => attach(f, f.store, { policy: { mode }, loadStore: async () => { loads++; return f.store; } })); assert.equal(loads, 0);
    }
    const db = new DatabaseSync(f.request.databasePath); db.exec("UPDATE historical_imports SET sealed=0"); db.close();
    await assert.rejects(() => f.historical.prepareObserver());
  } finally { await f.clean(); }
});

test("closure during a body read withholds the late prepared result and disposal joins the issued read", async () => {
  const entered = gate(), release = gate(); let settled = false;
  const f = await fixture(2, store => ({ ...store, async readHistoricalEntriesBound(r) { entered.release(); await release.promise; const result = await store.readHistoricalEntriesBound(r); settled = true; return result; } }));
  try {
    const pending = f.historical.prepareObserver(); const refused = assert.rejects(pending);
    await entered.promise; f.access.close(); let disposed = false;
    const disposal = f.access.dispose().then(() => { disposed = true; }); await Promise.resolve();
    assert.equal(disposed, false); assert.equal(settled, false);
    release.release(); await refused; await disposal; assert.equal(settled, true); assert.equal(disposed, true);
    assert.equal(ok(await f.store.readHistoricalStageProgress({ ...f.request, stage: "observer" })).revision, "0");
  } finally { release.release(); await f.clean(); }
});

test("Reflector uses a stable finite cut and a nonempty 64KiB text prefix without skipping the next observation", async () => {
  const cuts: unknown[] = [], bodies: string[] = []; let move: (() => Promise<void>) | undefined;
  const f = await fixture(3, store => ({ ...store,
    async readHistoricalSourceHeaders(r) { assert.fail("Reflector must not hydrate source headers"); },
    async readHistoricalEntriesBound(r) { assert.fail("Reflector must not hydrate source bodies"); },
    async prepareHistoricalReflector() { assert.fail("body-lookahead prepare"); },
    async readHistoricalRecordHeaders(r) { cuts.push(r.cut); const result = await store.readHistoricalRecordHeaders(r); if (!r.cut && move) { const run = move; move = undefined; await run(); } return result; },
    async readHistoricalRecordBody(r) { bodies.push(r.header.id); return store.readHistoricalRecordBody(r); },
  }));
  try {
    const baseline = ok(await f.store.readProjectionState({ databasePath: f.request.databasePath, scope: f.scope }));
    // Each commit fits, but the header page's aggregate text exceeds the stage candidate limit.
    for (let i = 0; i < 2; i++) {
      const input = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 1, maxBytes: BYTES })); assert.ok(input);
      await commit(f, input, [observed(`o-${i}`, input, "x".repeat(60000))]);
    }
    const next = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 1, maxBytes: BYTES })); assert.ok(next);
    move = async () => { await commit(f, next, [observed("later", next)]); };
    const first = await f.historical.prepareReflector(); assert.ok(first);
    assert.equal(first.upperObserverRevision, "2"); assert.equal(first.expectedStageRevision, "0"); assert.equal(first.after, null);
    assert.equal(first.observations.length, 1); assert.ok(first.observations.reduce((sum, o) => sum + Buffer.byteLength(o.record.text), 0) <= 65536); assert.equal(first.limit, first.observations.length);
    assert.equal(bodies.length, first.limit + 1, "only the individually authorized nonfitting record is read, then stop");
    assert.ok(!bodies.includes("later")); assert.deepEqual(cuts.slice(0, 2), [null, { observerRevision: "2", reflectorRevision: "0", reflectedAfter: null }]);
    ok(await f.store.commitHistoricalReflector({ databasePath: f.request.databasePath, scope: f.scope, batchId: "reflect-first", input: first, records: [] }));
    bodies.length = 0;
    const second = await f.historical.prepareReflector(); assert.ok(second); assert.equal(second.expectedStageRevision, "1"); assert.equal(second.upperObserverRevision, "3");
    assert.deepEqual(second.after, first.observations.at(-1)!.header.coordinate); assert.equal(second.observations.at(-1)!.header.id, "later");
    assert.equal(first.limit + second.limit, 3); assert.equal(second.observations[0].header.id, "o-1", "nonfitting record remains next, not skipped"); assert.equal(bodies.length, second.limit);
    const inventory = manifest(second), stage = f.historical.createStagePolicy(inventory);
    assert.equal((await stage.guard({ action: "model_request", manifest: inventory }, () => true)).status, "allowed"); stage.dispose();
    ok(await f.store.commitHistoricalReflector({ databasePath: f.request.databasePath, scope: f.scope, batchId: "reflect-second", input: second, records: [] }));
    assert.equal(await f.historical.prepareReflector(), null);
    assert.deepEqual(ok(await f.store.readProjectionState({ databasePath: f.request.databasePath, scope: f.scope })), baseline);
    assert.equal(ok(await f.store.readRecordHeader({ databasePath: f.request.databasePath, scope: f.scope, recordId: "o-0", upperRevision: null, maxBytes: 1024 * 1024 })).header, null);
    const before = await readFile(f.request.databasePath); await f.historical.prepareReflector(); assert.deepEqual(await readFile(f.request.databasePath), before);
  } finally { await f.clean(); }
});

test("fragment integrity permission remains parent-bound and old policy captures its own prepared tuple", async () => {
  const f = await fixture(2, s => s, "openclaw-2026.11.5/session-v3", "x".repeat(135000));
  try {
    const binding = loadNativeBinding(fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url)));
    const bound = manifest((await f.historical.prepareObserver())!)[0].scope;
    const headers = ok(await f.store.readHistoricalSourceHeaders({ ...f.request, startOrdinal: "0", limit: 2, maxBytes: BYTES })).headers;
    let deniedId: string | undefined, bodies = 0;
    const access = createHistoricalScopeAccess(f.descriptor, { scope: f.scope, bound, databasePath: f.request.databasePath,
      store: { ...f.store, async readHistoricalEntriesBound(r) { bodies++; return f.store.readHistoricalEntriesBound(r); } },
      live() { assert.equal(f.access.signal.aborted, false); }, current: async () => {}, supervise: op => op(),
      manifest: input => Object.freeze(structuredClone(input)),
      boundary(_mode, inventory, check) {
        const made = createPolicyBoundary(bound, { apiVersion: 3,
          async resolvePolicyContext() { await check(); return { scope: bound, policyRevision: "fixture", classificationMode: "not_configured", trustedCaller: "fixture" }; },
          async authorizeAccess({ request }: any) { await check(); return { status: JSON.stringify(request.manifest) === JSON.stringify(inventory) && !inventory.some(m => m.id === deniedId) ? "allowed" : "denied" }; },
          attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} });
        assert.equal(made.status, "allowed"); if (made.status !== "allowed") assert.fail(); return made.value;
      } });
    deniedId = headers[0].source.entryId;
    await assert.rejects(() => access.prepareObserverWork(binding)); assert.equal(bodies, 0, "metadata cannot authorize parent body");
    deniedId = undefined;
    const whole = await access.prepareObserverWork(binding); assert.ok(whole); assert.equal(whole.kind, "whole"); if (whole.kind !== "whole") assert.fail();
    const wholeInventory = manifest(whole.input), old = access.createStagePolicy(wholeInventory);
    await commit(f, whole.input);
    const fragment = await access.prepareObserverWork(binding); assert.ok(fragment); assert.equal(fragment.kind, "fragment");
    const inventory = fragment.sources.map(s => ({ kind: "source" as const, id: s.source.entryId, scope: s.scope, contentDigest: s.source.contentDigest, classification: nc }));
    const stage = access.createStagePolicy(inventory);
    deniedId = headers[1].source.entryId;
    for (const action of ["model_request", "commit"] as const) {
      let effects = 0;
      assert.notEqual((await stage.guard({ action, manifest: inventory }, () => { effects++; })).status, "allowed"); assert.equal(effects, 0);
      assert.equal((await old.guard({ action, manifest: wholeInventory }, () => true)).status, "allowed", "later fragment preparation cannot replace old parent tuple");
    }
    deniedId = headers[0].source.entryId;
    assert.notEqual((await old.guard({ action: "model_request", manifest: wholeInventory }, () => assert.fail())).status, "allowed");
    assert.equal((await stage.guard({ action: "model_request", manifest: inventory }, () => true)).status, "allowed");
    deniedId = "historical-import:history";
    assert.notEqual((await stage.guard({ action: "commit", manifest: inventory }, () => assert.fail())).status, "allowed");
    stage.dispose(); old.dispose();
  } finally { await f.clean(); }
});

test("saved historical labels refuse rather than downgrade and raw source corruption is not hydrated for Reflector", async () => {
  const f = await fixture();
  try {
    const input = ok(await f.store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: BYTES })); assert.ok(input);
    const record = observed("labeled", input);
    const label = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "unknown" } as const;
    await commit(f, input, [{ ...record, metadata: { ...record.metadata, proposedClassification: label, admittedClassification: label } }]);
    const db = new DatabaseSync(f.request.databasePath); db.exec("UPDATE historical_entries SET raw_json='{}'"); db.close();
    await assert.rejects(() => f.historical.prepareReflector());
    assert.equal(ok(await f.store.readHistoricalStageProgress({ ...f.request, stage: "reflector" })).revision, "0");
  } finally { await f.clean(); }
});
