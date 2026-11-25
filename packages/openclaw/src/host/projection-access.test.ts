import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult, RuntimeStore, SaveProjection, ProjectionHead, CapturedTurn } from "@efpiva/observational-memory/runtime-store";
import { addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccess, SessionAccessOptions } from "./session-access.ts";
import { ownSelectedProjectionReply } from "./projection-access.ts";
import type { PreparedSelectedProjection } from "./projection-access.ts";
import type { ProjectionNativeRead, ProjectionSdk, ProjectionSourcePreparation } from "./projection-native-source.ts";
import type { ProtectedProjectionMemory } from "./session-access.ts";
import { PROJECTION_SOURCE_PROFILE } from "./projection-source.ts";

const binding = loadNativeBinding(addonPath), store = binding.runtimeStore;
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
const unavailable = /^Error: OM_PROJECTION_UNAVAILABLE$/;
const sha = (v: string) => createHash("sha256").update(v).digest("hex");
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
type View = Pick<NativeBinding, "renderCurrentMemory" | "selectMemoryOrientation">;

async function fixture(options: {
  count?: number; classified?: boolean; policy?: string; save?: boolean; idBytes?: number;
  store?: (s: RuntimeStore) => RuntimeStore; view?: View;
} = {}) {
  const f = await captureFixture(), consumer = f.consumer();
  const attachments: SessionAccess[] = [];
  let valid = true, callbacks = 0;
  const attachOptions: SessionAccessOptions = { host: f.host, config: f.config, environment: target,
    loadSdk: async () => f.sdk, loadStore: async () => options.store?.(store) ?? store,
    loadMemoryView: async () => options.view ?? binding,
    assertProjectionInvocationCurrent() { callbacks++; if (!valid) throw Error("private callback detail"); } };
  async function attach(overrides: Partial<SessionAccessOptions> = {}) {
    const result = await createSessionAccess(activation, { ...attachOptions, ...overrides });
    assert.equal(result.status, "attached"); if (result.status !== "attached") assert.fail();
    attachments.push(result.binding); return result.binding;
  }
  try {
    function turn(id = "accepted") {
      const value = f.turn(id);
      if (options.idBytes) value.admission.generation = value.terminal.generation = "g".repeat(900);
      if (id !== "accepted") {
        value.messages[0].content += ` ${id}`;
        value.messages[1].content += ` ${id}`;
      }
      return value;
    }
    await consumer.commitTurn(turn());
    const access = await attach(), [scope] = await access.discoverScopes(), scoped = access.forProjectionScope!(scope);
    const native = { databasePath: access.identity.databasePath, scope };
    let next = 0;
    async function advance(count: number, initial = false) {
      if (!initial) {
        const value = turn(`turn-${next}`);
        value.admission.entryId = `user-${next}`; value.terminal.entryId = `assistant-${next}`;
        value.terminal.effectiveParentId = value.admission.entryId;
        await consumer.commitTurn(value);
      }
      const input = ok(await store.prepareObserver({ ...native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
      const label = options.classified ? { kind: "classified" as const, catalogId: "restricted", labelIds: ["private"], basis: "inherited" as const, explanation: null } : { kind: "not_configured" as const };
      const records: MemoryRecord[] = Array.from({ length: count }, () => {
        const id = `o-${next++}${"x".repeat(options.idBytes ?? 0)}`;
        return { id, text: `Saved body 雪 ${id.slice(0, 10)}`, metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
          proposedClassification: label, admittedClassification: label, policyRevision: "fixture", explanation: null },
        derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } };
      });
      // Empty examination still needs a unique following capture ID.
      if (!count) next++;
      ok(await store.commitObserver({ ...native, input, batchId: `observed-${next}`, records }));
    }
    let remaining = options.count ?? 1, initial = true;
    do { const n = Math.min(64, remaining); await advance(n, initial); remaining -= n; initial = false; } while (remaining);
    async function request(selectionId = "S1", expectedPredecessor: ProjectionHead | null = null): Promise<SaveProjection> {
      const state = ok(await store.readProjectionState(native)), bodies = [];
      for (const { header } of state.snapshot.active) { const body = ok(await store.readRecordBound({ ...native, header, upperRevision: state.snapshot.cut, maxBytes: 2097152 })); assert.ok(body); bodies.push(body); }
      const page = ok(await store.page({ ...native, afterRevision: "0", upperRevision: state.checkpoint.current, limit: 64, maxBytes: 8388608 }));
      const turns = page.targets.map((c, i) => ({ advancementId: c.target.advancementId, recordedRevision: c.recordedRevision,
        deliveredMessagesDigest: c.target.deliveredMessagesDigest, entries: [
          { entryId: c.target.admission.anchor.entryId, effectiveParentId: c.target.admission.anchor.effectiveParentId, visibleOrdinal: String(i * 2 + 1), completeMessageSha256: sha(`user-${i}`) },
          { entryId: c.target.terminal.entryId, effectiveParentId: c.target.terminal.effectiveParentId, visibleOrdinal: String(i * 2 + 2), completeMessageSha256: sha(`assistant-${i}`) },
        ] }));
      return { selectionId, expectedPredecessor, state, bodies, policyBinding: options.policy ?? sha(JSON.stringify(f.config)), source: {
        readerProfile: "synthetic-complete-v1", readerStart: "transcript", expectedOwner: page.targets[0].target.owner,
        selectedTerminalCursor: "opaque-fixture-cursor", selectedTerminalEntryId: turns.at(-1)!.entries.at(-1)!.entryId,
        selectedPrefixMessageCount: turns.length * 2, selectedTurnCount: turns.length, turns,
      } };
    }
    if (options.save !== false) ok(await store.saveProjection({ ...native, request: await request() }));
    async function memory() { const r = await scoped.prepareSelectedProjection(); assert.equal(r.status, "prepared"); if (r.status !== "prepared") assert.fail(); return r.memory; }
    return { ...f, access, scoped, scope, native, attach, attachOptions, advance, request, memory,
      invalidate() { valid = false; }, callbacks: () => callbacks,
      async clean() { await Promise.all(attachments.map(a => a.dispose())); await consumer.dispose(); await f.clean(); } };
  } catch (e) { await Promise.all(attachments.map(a => a.dispose())); await consumer.dispose(); await f.clean(); throw e; }
}

test("opt-in common memory never hydrates a legacy selection or prepares its source graph", async () => {
  const f = await fixture();
  try {
    const saved = ok(await store.readSelectedProjection(f.native));
    const config = { ...f.config, backfill: { ...f.config.backfill, enabled: true } };
    f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: true };
    let stateReads = 0, bodyReads = 0, viewLoads = 0;
    const access = await f.attach({ config,
      loadMemoryView: async () => { viewLoads++; return binding; },
      loadStore: async () => ({ ...store,
        async readProjectionState(r) { stateReads++; return store.readProjectionState(r); },
        async readRecordBound(r) { bodyReads++; return store.readRecordBound(r); },
      }),
    });
    const scope = access.forProjectionScope!((await access.discoverScopes())[0]);
    assert.deepEqual(await scope.prepareSelectedProjection(), { status: "unusable", reason: "legacy_memory" });
    await assert.rejects(scope.prepareProjectionMemory(), unavailable);
    assert.deepEqual({ stateReads, bodyReads, viewLoads }, { stateReads: 0, bodyReads: 0, viewLoads: 0 });
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)), saved, "refusal does not clear or rewrite legacy S1");
  } finally { await f.clean(); }
});

test("projection failure notes identify selected currentness and exposure without changing refusal", async () => {
  const f = await fixture();
  try {
    for (const kind of ["head", "consumer"] as const) {
      const notes: string[] = [];
      const access = await f.attach({ noteProjectionFailure(site, reason = "UNAVAILABLE") { notes.push(`${site}_${reason}`); } });
      const scoped = access.forProjectionScope!((await access.discoverScopes())[0]);
      const selected = await scoped.prepareSelectedProjection(); assert.equal(selected.status, "prepared"); if (selected.status !== "prepared") assert.fail();
      if (kind === "head") ok(await store.saveProjection({ ...f.native, request: await f.request("S2", selected.memory.selected.head) }));
      await assert.rejects(scoped.exposeSelectedProjection(selected.memory, () => { throw Error("SECRET consumer text"); }), unavailable);
      assert.equal(notes[0], kind === "head" ? "SELECTED_CURRENT_MISMATCH" : "EXPOSURE_UNAVAILABLE");
      assert.ok(notes.every(n => !n.includes("SECRET")));
    }
  } finally { await f.clean(); }
});

test("callback-owned exact-session capability is exclusive, catalog-bound and unavailable to background/actor owners", async () => {
  const f = await fixture();
  try {
    assert.throws(() => f.access.forScope(f.scope), /OM_SESSION_ACCESS_REFUSED/);
    assert.throws(() => f.access.forProjectionScope!({ ...f.scope, lineageId: "foreign" }), /OM_SESSION_ACCESS_REFUSED/);
    assert.deepEqual(Object.keys(f.scoped).sort(), ["exposeSelectedProjection", "prepareProjectionMemory", "prepareProjectionSource", "prepareSelectedProjection", "revalidateSelectedProjectionSource", "saveProjection", "scope"]);
    for (const actor of [false, true]) {
      const ordinary = await f.attach({ assertProjectionInvocationCurrent: undefined, ...(actor ? { assertActorInvocationCurrent() {} } : {}) });
      assert.equal("forProjectionScope" in ordinary, false);
      assert.ok(ordinary.forScope((await ordinary.discoverScopes())[0]));
    }
    const before = f.lookups.length, calls = f.callbacks(); await f.memory();
    assert.ok(f.lookups.length > before && f.callbacks() > calls);
    assert.ok(f.lookups.every((r: any) => r.storePath === f.legacyStore && r.readConsistency === "latest"));
    let effects = 0;
    await assert.rejects(() => createSessionAccess(activation, { ...f.attachOptions, assertActorInvocationCurrent() {}, loadSdk: async () => { effects++; throw Error(); } }), /OM_SESSION_ACCESS_REFUSED/);
    assert.equal(effects, 0);
  } finally { await f.clean(); }
});

test("reconstructs and exposes saved S1 after later P2 with exact canonical text and no archive/stage mutation", async () => {
  const reads: Parameters<RuntimeStore["readRecordBound"]>[0][] = [];
  const f = await fixture({ store: s => ({ ...s, async readRecordBound(r) { reads.push(r); return s.readRecordBound(r); },
    async prepareObserver() { assert.fail("no source preparation"); }, async readSourceHeader() { assert.fail("no source headers"); },
    async readSourceBound() { assert.fail("no source hydration"); }, async saveProjection() { assert.fail("no saving"); },
    async putVectors() { assert.fail("no indexing"); }, async commitObserver() { assert.fail("no stage writes"); },
  }) });
  try {
    const s1 = ok(await store.readSelectedProjection(f.native)).selected!;
    await f.advance(1);
    const before = ok(await store.readProjectionState(f.native)), bytes = await readFile(f.native.databasePath);
    const memory = await f.memory();
    assert.deepEqual(memory.selected, s1); assert.deepEqual(memory.input.snapshot, s1.manifest.state.snapshot);
    assert.notEqual(before.snapshot.cut, memory.input.snapshot.cut);
    assert.deepEqual(reads.map(r => [r.header, r.upperRevision]), s1.manifest.state.snapshot.active.map(p => [p.header, s1.manifest.state.snapshot.cut]));
    const canonical = await binding.renderCurrentMemory(memory.input); assert.equal(canonical.status, "rendered"); if (canonical.status !== "rendered") assert.fail();
    assert.deepEqual(memory.rendering, canonical.result);
    let consumers = 0;
    const inert = await f.scoped.exposeSelectedProjection(memory, text => { consumers++; assert.equal(text, canonical.result.text); assert.equal(sha(text), s1.manifest.rendering.textSha256); return { context: text }; });
    assert.deepEqual(inert, { context: canonical.result.text }); assert.equal(consumers, 1);
    assert.deepEqual(ok(await store.readProjectionState(f.native)), before); assert.deepEqual(await readFile(f.native.databasePath), bytes);
    for (const foreign of [structuredClone(memory), { ...memory }, await f.scoped.prepareProjectionMemory()]) {
      assert.throws(() => f.scoped.exposeSelectedProjection(foreign as PreparedSelectedProjection, () => assert.fail()), unavailable);
    }
    const other = f.access.forProjectionScope!(f.scope);
    assert.throws(() => other.exposeSelectedProjection(memory, () => assert.fail()), unavailable);
    const owner = await f.attach(), otherOwner = owner.forProjectionScope!((await owner.discoverScopes())[0]);
    assert.throws(() => otherOwner.exposeSelectedProjection(memory, () => assert.fail()), unavailable);
  } finally { await f.clean(); }
});

test("known null and verified policy mismatch are distinct and never hydrate bodies", async () => {
  for (const kind of ["null", "policy"] as const) {
    let reads = 0;
    const f = await fixture({ save: kind !== "null", policy: "old-policy", store: s => ({ ...s, async readRecordBound(r) { reads++; return s.readRecordBound(r); } }) });
    try {
      const notes: string[] = [], access = await f.attach({ noteProjectionFailure(site) { notes.push(site); } });
      const scoped = access.forProjectionScope!((await access.discoverScopes())[0]);
      assert.deepEqual(await scoped.prepareSelectedProjection(), kind === "null" ? { status: "no_selection" } : { status: "unusable", reason: "policy_changed" });
      assert.equal(reads, 0); assert.deepEqual(notes, []);
    }
    finally { await f.clean(); }
  }
});

test("actual addon no-selection reply requires the current runtime envelope, not legacy v2", async () => {
  const f = await fixture({ save: false });
  try {
    const reply = await store.readSelectedProjection(f.native);
    assert.equal(reply.wireVersion, 3);
    assert.deepEqual(ownSelectedProjectionReply(reply, f.scope), { processingStart: "0", selected: null });
    assert.throws(() => ownSelectedProjectionReply({ ...reply, wireVersion: 2 }, f.scope), unavailable);
  } finally { await f.clean(); }
});

for (const kind of ["storage", "throw", "null", "corruption", "scope", "window", "wire", "legacy"] as const) test(`selected ${kind} reply is unavailable, never no-selection`, async () => {
  let reads = 0;
  const f = await fixture({ store: s => ({ ...s,
    async readSelectedProjection(r) {
      if (kind === "storage") return { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" };
      if (kind === "throw") throw Error("private storage diagnostic");
      const reply = structuredClone(await s.readSelectedProjection(r)); if (reply.status !== "ok") return reply;
      if (kind === "null") (reply as any).result = null;
      else if (kind === "wire" || kind === "legacy") (reply as any).wireVersion = kind === "legacy" ? 2 : 999;
      else if (kind === "scope") reply.scope.sessionId = "foreign";
      else if (kind === "window") (reply.result as any).processingStart = "99";
      else (reply.result.selected!.head as any).digest = "0".repeat(64);
      return reply;
    }, async readRecordBound(r) { reads++; return s.readRecordBound(r); },
  }) });
  try { await assert.rejects(() => f.scoped.prepareSelectedProjection(), unavailable); assert.equal(reads, 0); }
  finally { await f.clean(); }
});

test("metadata is owned before subsequent authority awaits can mutate dependency replies", async () => {
  let pending: any, mutations = 0;
  const f = await fixture({ store: s => ({ ...s, async readSelectedProjection(r) {
    const reply = structuredClone(await s.readSelectedProjection(r)); pending = reply; return reply;
  } }) });
  try {
    const lookup = f.host.getSessionEntryAsync;
    f.host.getSessionEntryAsync = async r => {
      if (pending?.status === "ok" && pending.result.selected) { pending.result.selected.head.digest = "0".repeat(64); pending = undefined; mutations++; }
      return lookup(r);
    };
    const memory = await f.memory();
    assert.deepEqual(memory.selected, ok(await store.readSelectedProjection(f.native)).selected);
    assert.ok(mutations > 0);
    assert.equal(await f.scoped.exposeSelectedProjection(memory, text => text), memory.rendering.text);
  } finally { await f.clean(); }
});

for (const kind of ["missing", "header", "text", "cut"] as const) test(`exact ${kind} body mismatch refuses the full saved view`, async () => {
  let reads = 0;
  const f = await fixture({ count: 2, store: s => ({ ...s, async readRecordBound(r) {
    reads++; if (kind === "cut") return s.readRecordBound({ ...r, upperRevision: "0" });
    const reply = structuredClone(await s.readRecordBound(r)); if (reply.status !== "ok" || !reply.result) return reply;
    if (kind === "missing") return { ...reply, result: null };
    if (kind === "header") (reply.result.header as any).id = "foreign";
    else (reply.result.record as any).text = "substitution";
    return reply;
  } }) });
  try { await assert.rejects(() => f.scoped.prepareSelectedProjection(), unavailable); assert.equal(reads, 1); }
  finally { await f.clean(); }
});

for (const kind of ["identity", "text", "digest", "bytes", "estimate", "renderer", "estimator", "ids"] as const) test(`renderer ${kind} mismatch cannot prepare saved exposure`, async () => {
  const f = await fixture({ view: { ...binding, async renderCurrentMemory(input) {
    const reply = structuredClone(await binding.renderCurrentMemory(input)); if (reply.status !== "rendered") return reply;
    if (kind === "identity") (reply.result.identity as any).cut = "0";
    else if (kind === "text") (reply.result as any).text += "substitution";
    else if (kind === "digest") (reply.result as any).textSha256 = "0".repeat(64);
    else if (kind === "bytes") (reply.result as any).emittedBytes++;
    else if (kind === "estimate") (reply.result as any).estimatedTokens++;
    else if (kind === "renderer") (reply.result as any).rendererVersion = "other";
    else if (kind === "estimator") (reply.result as any).estimatorVersion = "other";
    else (reply.result as any).selectedIds = [];
    return reply;
  } } });
  try { await assert.rejects(() => f.scoped.prepareSelectedProjection(), unavailable); }
  finally { await f.clean(); }
});

test("restricted saved header denies before hydration; empty complete memory exposes its exact nonempty carrier", async () => {
  for (const classified of [true, false]) {
    let reads = 0;
    const f = await fixture({ classified, count: classified ? 1 : 0, store: s => ({ ...s, async readRecordBound(r) { reads++; return s.readRecordBound(r); } }) });
    try {
      if (classified) await assert.rejects(() => f.scoped.prepareSelectedProjection(), unavailable);
      else { const m = await f.memory(); assert.deepEqual(m.input.bodies, []); assert.deepEqual(m.rendering.selectedIds, []); assert.ok(m.rendering.text.length > 0);
        assert.equal(await f.scoped.exposeSelectedProjection(m, text => text), m.rendering.text); }
      assert.equal(reads, 0);
    } finally { await f.clean(); }
  }
});

for (const kind of ["items", "bytes"] as const) test(`complete exposure manifest ${kind} bound refuses before any body read`, async () => {
  let reads = 0;
  const f = await fixture({ count: kind === "items" ? 129 : 128, idBytes: kind === "bytes" ? 1000 : 0,
    store: s => ({ ...s, async readRecordBound(r) { reads++; return s.readRecordBound(r); } }) });
  try { await assert.rejects(() => f.scoped.prepareSelectedProjection(), unavailable); assert.equal(reads, 0); }
  finally { await f.clean(); }
});

for (const change of ["replacement", "callback", "reset", "head"] as const) test(`${change} during preparation withholds stale output without switching selection`, async () => {
  const entered = gate(), release = gate(); let reads = 0;
  const f = await fixture({ store: s => ({ ...s, async readRecordBound(r) { reads++; const reply = await s.readRecordBound(r); entered.release(); await release.promise; return reply; } }) });
  try {
    const pending = f.scoped.prepareSelectedProjection(), rejected = assert.rejects(pending);
    await entered.promise;
    if (change === "replacement") f.setSession("replacement");
    else if (change === "callback") f.invalidate();
    else if (change === "reset") assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    else { const selected = ok(await store.readSelectedProjection(f.native)).selected!; ok(await store.saveProjection({ ...f.native, request: await f.request("S2", selected.head) })); }
    release.release(); await rejected; assert.equal(reads, 1);
  } finally { release.release(); await f.clean(); }
});

for (const change of ["replacement", "callback", "reset", "head"] as const) test(`${change} before exposure prevents the consumer`, async () => {
  const f = await fixture();
  try {
    const memory = await f.memory(); let consumers = 0;
    if (change === "replacement") f.setSession("replacement");
    else if (change === "callback") f.invalidate();
    else if (change === "reset") assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    else ok(await store.saveProjection({ ...f.native, request: await f.request("S2", memory.selected.head) }));
    await assert.rejects(async () => f.scoped.exposeSelectedProjection(memory, () => { consumers++; return "stale"; }));
    assert.equal(consumers, 0);
  } finally { await f.clean(); }
});

for (const change of ["replacement", "callback", "reset", "head", "disable", "retire"] as const) test(`${change} during inert consumer withholds its result`, async () => {
  const entered = gate(), release = gate(), f = await fixture();
  try {
    const m = await f.memory(); let consumers = 0;
    const pending = f.scoped.exposeSelectedProjection(m, async text => { consumers++; entered.release(); await release.promise; return { context: text }; });
    const rejected = assert.rejects(pending, unavailable); await entered.promise;
    if (change === "replacement") f.setSession("replacement");
    else if (change === "callback") f.invalidate();
    else if (change === "reset") assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    else if (change === "disable") f.cfg.plugins.entries["observational-memory"].enabled = false;
    else if (change === "retire") ok(await store.retire(f.native));
    else ok(await store.saveProjection({ ...f.native, request: await f.request("S2", m.selected.head) }));
    release.release(); await rejected; assert.equal(consumers, 1);
  } finally { release.release(); await f.clean(); }
});

for (const operation of ["read", "consumer"] as const) test(`dispose joins issued local ${operation} and synchronously closes admission`, async () => {
  const entered = gate(), release = gate();
  const f = await fixture({ store: s => ({ ...s, async readRecordBound(r) { const reply = await s.readRecordBound(r); if (operation === "read") { entered.release(); await release.promise; } return reply; } }) });
  try {
    const memory = operation === "consumer" ? await f.memory() : undefined;
    const pending = memory ? f.scoped.exposeSelectedProjection(memory, async text => { entered.release(); await release.promise; return text; }) : f.scoped.prepareSelectedProjection();
    const rejected = assert.rejects(pending); await entered.promise;
    let disposed = false; const disposing = f.access.dispose().then(() => { disposed = true; });
    assert.equal(f.access.signal.aborted, true); await Promise.resolve(); assert.equal(disposed, false);
    await assert.rejects(() => f.scoped.prepareSelectedProjection());
    assert.throws(() => f.access.forProjectionScope!(f.scope));
    if (memory) assert.throws(() => f.scoped.exposeSelectedProjection(memory, () => assert.fail()));
    release.release(); await rejected; await disposing; assert.equal(disposed, true);
  } finally { release.release(); await f.clean(); }
});

for (const kind of ["partial", "empty", "corrupt", "scope", "error"] as const) test(`finite captured ${kind} page is unavailable before native reads`, async () => {
  let calls = 0;
  const f = await sourceFixture({ store: s => ({ ...s, async page(r) {
    calls++;
    assert.equal(r.afterRevision, "0"); assert.equal(r.limit, 64); assert.equal(r.maxBytes, 1048576);
    assert.notEqual(r.upperRevision, null);
    const reply = structuredClone(await s.page(r));
    if (reply.status !== "ok") return reply;
    if (kind === "partial") reply.result.hasMore = true;
    if (kind === "empty") { reply.result.targets = []; reply.result.afterRevision = "0"; }
    if (kind === "corrupt") reply.result.targets[0].messagesJson = "[]";
    if (kind === "scope") reply.scope.sessionId = "other";
    if (kind === "error") return { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" };
    return reply;
  } }) });
  try {
    const memory = await f.scoped.prepareProjectionMemory();
    await assert.rejects(() => f.scoped.prepareProjectionSource(memory), unavailable);
    assert.equal(calls, 1); assert.equal(f.reader.calls.length, 0); assert.equal(f.loads(), 0);
  } finally { await f.clean(); }
});

test("dispose joins an already-issued finite capture page and never starts native reading afterward", async () => {
  const entered = gate(), release = gate();
  const f = await sourceFixture({ store: s => ({ ...s, async page(r) {
    const reply = await s.page(r); entered.release(); await release.promise; return reply;
  } }) });
  try {
    const memory = await f.scoped.prepareProjectionMemory(), pending = f.scoped.prepareProjectionSource(memory), rejected = assert.rejects(pending);
    await entered.promise;
    let disposed = false; const disposing = f.access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    release.release(); await rejected; await disposing;
    assert.equal(disposed, true); assert.equal(f.reader.calls.length, 0);
  } finally { release.release(); await f.clean(); }
});

test("captures and public pages are owned before following authority awaits can mutate replies", async () => {
  let pending: any, changes = 0;
  const f = await sourceFixture({ store: s => ({ ...s, async page(r) {
    const reply = structuredClone(await s.page(r)); pending = reply; return reply;
  } }) });
  try {
    const memory = await f.scoped.prepareProjectionMemory(), original = f.host.getSessionEntryAsync;
    let lastReply = 0;
    f.host.getSessionEntryAsync = async r => {
      if (pending) { pending.result.targets[0].messagesJson = "[]"; pending = undefined; changes++; }
      while (lastReply < f.reader.replies.length) {
        const reply = f.reader.replies[lastReply++];
        if (reply.entries.length) { reply.entries[0].message.content = "mutated after read"; changes++; }
      }
      return original(r);
    };
    const result = prepared(await f.scoped.prepareProjectionSource(memory));
    assert.equal(result.correspondence.source.sourcePage.entries[0].message.content, "accepted é");
    assert.notEqual(result.correspondence.source.captures[0].messagesJson, "[]");
    assert.ok(changes >= 4);
  } finally { await f.clean(); }
});

for (const kind of ["digest", "parent", "ordinal", "owner", "cursor"] as const) test(`saved source ${kind} cannot silently substitute current P2`, async () => {
  const f = await sourceFixture();
  try {
    const p2 = await f.scoped.prepareProjectionMemory(), bundle = prepared(await f.scoped.prepareProjectionSource(p2));
    const source = structuredClone(bundle.source) as any;
    if (kind === "digest") source.turns[0].entries[0].completeMessageSha256 = "f".repeat(64);
    if (kind === "parent") source.turns[0].entries[0].effectiveParentId = "other";
    if (kind === "ordinal") source.turns[0].entries.forEach((e: any) => { e.visibleOrdinal = String(Number(e.visibleOrdinal) + 10); });
    if (kind === "owner") source.expectedOwner.pluginId = "other";
    if (kind === "cursor") source.selectedTerminalCursor = "unrecognized-opaque";
    const savedReply = await store.saveProjection({ ...f.native, request: { selectionId: "saved-mismatch", expectedPredecessor: null, state: p2.state,
      bodies: p2.input.bodies, source, policyBinding: sha(JSON.stringify(f.config)) } });
    if (kind === "parent" || kind === "owner") {
      // The real store already binds these descriptors to its accepted containers.
      assert.deepEqual(savedReply, { wireVersion: 3, status: "error", code: "INVALID_REQUEST" });
      assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null); return;
    }
    ok(savedReply);
    const saved = await f.scoped.prepareSelectedProjection(); assert.equal(saved.status, "prepared"); if (saved.status !== "prepared") assert.fail();
    if (kind === "cursor") await assert.rejects(() => f.scoped.revalidateSelectedProjectionSource(saved.memory), unavailable);
    else assert.deepEqual(await f.scoped.revalidateSelectedProjectionSource(saved.memory), { status: "incompatible", reason: "source_mismatch" });
    assert.equal(ok(await store.readSelectedProjection(f.native)).selected!.head.selectionId, "saved-mismatch");
  } finally { await f.clean(); }
});

class PublicFence extends Error {}
function prepared<M>(result: ProjectionSourcePreparation<M>) {
  assert.equal(result.status, "prepared", JSON.stringify(result));
  if (result.status !== "prepared") assert.fail();
  return result.bundle;
}
/** Finite fake of the PUBLIC facade, backed by independently loaded real accepted containers. */
function publicReader(captures: CapturedTurn[]) {
  const calls: ProjectionNativeRead[] = [], cursors = new Map<string, number>();
  const entries = captures.flatMap(c => {
    const messages = JSON.parse(c.messagesJson) as any[];
    return messages.map((message, i) => ({ message, role: message.role,
      entryId: (i === 0 ? c.target.admission.anchor : c.target.terminal).entryId,
      parentId: (i === 0 ? c.target.admission.anchor : c.target.terminal).effectiveParentId,
      seq: 0 }));
  });
  entries.forEach((entry, i) => { entry.seq = i + 1; });
  // Deliberately do not encode a generation or position for production to inspect.
  entries.forEach((_, i) => cursors.set(`opaque-token-${String.fromCharCode(75 + i)}`, i + 1));
  const replies: any[] = [];
  const sdk: ProjectionSdk = { SessionTranscriptReadFenceError: PublicFence,
    async readSessionTranscriptVisibleMessageDelta(r) {
      calls.push(r);
      assert.deepEqual({ ...r, cursor: undefined, maxMessages: undefined }, { agentId: "main", sessionKey: "agent:main:main", sessionId: "old",
        storePath: r.storePath, start: "reset-window", maxBytes: 1048576, cursor: undefined, maxMessages: undefined });
      assert.ok(r.maxMessages > 0 && r.maxMessages <= 128);
      const after = r.cursor === undefined ? 0 : cursors.get(r.cursor);
      assert.notEqual(after, undefined, "only reader-issued opaque cursors");
      const selected = entries.slice(after!, after! + r.maxMessages), end = after! + selected.length;
      const reply = { kind: "page", cursor: [...cursors].find(([, index]) => index === end)![0],
        entries: structuredClone(selected), hasMore: end < entries.length,
        serializedBytes: selected.reduce((n, e) => n + Buffer.byteLength(JSON.stringify(e)) + 1, 0) };
      replies.push(reply); return reply;
    } };
  return { sdk, calls, entries, replies };
}
async function sourceFixture(options: Parameters<typeof fixture>[0] = {}) {
  const f = await fixture({ save: false, ...options });
  const captures = ok(await store.page({ ...f.native, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 1048576 })).targets;
  // An accepted but unexamined exchange is raw suffix, not part of P2 selection.
  const raw = f.turn("raw-suffix");
  raw.admission.entryId = "raw-user"; raw.terminal.entryId = "raw-assistant"; raw.terminal.effectiveParentId = "raw-user";
  raw.messages[0].content = "raw question"; raw.messages[1].content = "raw answer";
  const consumer = f.consumer(); await consumer.commitTurn(raw); await consumer.dispose();
  const all = ok(await store.page({ ...f.native, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 1048576 })).targets;
  const reader = publicReader(all);
  let loads = 0;
  const access = await f.attach({ loadProjectionSdk: async () => { loads++; return reader.sdk; } });
  const scoped = access.forProjectionScope!((await access.discoverScopes())[0]);
  return { ...f, access, scoped, reader, captures, loads: () => loads };
}
async function saveSource(f: Awaited<ReturnType<typeof sourceFixture>>) {
  const p2 = await f.scoped.prepareProjectionMemory(), bundle = prepared(await f.scoped.prepareProjectionSource(p2));
  ok(await store.saveProjection({ ...f.native, request: { selectionId: "real-S1", expectedPredecessor: null,
    state: bundle.memory.state, bodies: bundle.memory.input.bodies, source: bundle.source,
    policyBinding: sha(JSON.stringify(f.config)) } }));
  const result = await f.scoped.prepareSelectedProjection();
  assert.equal(result.status, "prepared"); if (result.status !== "prepared") assert.fail();
  return result.memory;
}

test("guarded current source uses owned P2, exact configured target, finite captures and selected-terminal chaining without writes", async () => {
  const f = await sourceFixture();
  try {
    const memory = await f.scoped.prepareProjectionMemory(); assert.equal(f.loads(), 0);
    const other = f.access.forProjectionScope!(f.scope);
    for (const foreign of [structuredClone(memory), { ...memory }]) {
      assert.throws(() => f.scoped.prepareProjectionSource(foreign), unavailable);
    }
    assert.throws(() => other.prepareProjectionSource(memory), unavailable);
    assert.equal(f.reader.calls.length, 0);
    const before = await readFile(f.native.databasePath), state = ok(await store.readProjectionState(f.native));
    const bundle = prepared(await f.scoped.prepareProjectionSource(memory));
    assert.equal(bundle.memory, memory); assert.equal(f.loads(), 1);
    assert.ok(Object.isFrozen(bundle) && Object.isFrozen(bundle.source.turns[0].entries[0]) && Object.isFrozen(memory.state));
    assert.equal(bundle.source.readerProfile, PROJECTION_SOURCE_PROFILE); assert.equal(bundle.source.readerStart, "reset_window");
    assert.equal(bundle.source.selectedPrefixMessageCount, 2); assert.equal(bundle.source.selectedTurnCount, 1);
    assert.notEqual(bundle.source.selectedTerminalCursor, f.reader.replies[0].cursor);
    assert.deepEqual(f.reader.calls.map(r => [r.cursor, r.maxMessages]), [[undefined, 128], ["opaque-token-N", 128],
      [undefined, 2], ["opaque-token-L", 128], ["opaque-token-N", 128]]);
    assert.ok(f.reader.calls.every(r => r.storePath === f.legacyStore));
    assert.deepEqual(bundle.correspondence.source.captures.map(c => c.target.advancementId), f.captures.map(c => c.target.advancementId));
    assert.deepEqual(ok(await store.readProjectionState(f.native)), state); assert.deepEqual(await readFile(f.native.databasePath), before);
    assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
    for (const reply of f.reader.replies) { if (reply.entries.length) reply.entries[0].message.content = "mutated later"; }
    assert.equal(bundle.correspondence.source.sourcePage.entries[0].message.content, "accepted é");
    assert.throws(() => f.scoped.revalidateSelectedProjectionSource(memory as unknown as PreparedSelectedProjection), unavailable);
  } finally { await f.clean(); }
});

test("owned prefix refinement preserves examined descriptors and obtains the actual selected-terminal cursor", async () => {
  const f = await sourceFixture({ count: 65 });
  try {
    const memory = await f.scoped.prepareProjectionMemory();
    const full = prepared(await f.scoped.prepareProjectionSource(memory));
    assert.equal(full.source.selectedTurnCount, 2);
    const prefix = prepared(await f.scoped.prepareProjectionSource(memory, 1));
    assert.deepEqual(prefix.source.turns, full.source.turns);
    assert.equal(prefix.source.selectedTurnCount, 1); assert.equal(prefix.source.selectedPrefixMessageCount, 2);
    assert.equal(prefix.source.selectedTerminalEntryId, prefix.source.turns[0].entries.at(-1)!.entryId);
    assert.equal(prefix.source.selectedTerminalCursor, "opaque-token-L");
    assert.notEqual(prefix.source.selectedTerminalCursor, full.source.selectedTerminalCursor);
    for (const count of [0, -1, 1.5, 65, NaN]) assert.throws(() => f.scoped.prepareProjectionSource(memory, count), unavailable);
    await assert.rejects(() => f.scoped.prepareProjectionSource(memory, 3), unavailable);
  } finally { await f.clean(); }
});

test("saved S1 persists real source descriptors and revalidates independently with newer accepted/raw suffix and later Observer progress", async () => {
  const f = await sourceFixture();
  try {
    const memory = await saveSource(f), selected = ok(await store.readSelectedProjection(f.native));
    const p2 = await f.scoped.prepareProjectionMemory();
    assert.throws(() => f.scoped.prepareProjectionSource(memory as unknown as ProtectedProjectionMemory), unavailable);
    assert.throws(() => f.scoped.revalidateSelectedProjectionSource(p2 as unknown as PreparedSelectedProjection), unavailable);
    // Commit the raw suffix to the Observer without changing saved S1.
    const input = ok(await store.prepareObserver({ ...f.native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
    ok(await store.commitObserver({ ...f.native, input, batchId: "later-observer", records: [] }));
    const start = f.reader.calls.length, result = prepared(await f.scoped.revalidateSelectedProjectionSource(memory));
    assert.equal(result.memory, memory); assert.deepEqual(result.source, memory.selected.manifest.source);
    assert.deepEqual(f.reader.calls.slice(start).map(r => r.cursor), [undefined, "opaque-token-N", "opaque-token-L", "opaque-token-N"]);
    assert.equal(result.correspondence.source.sourcePage.entries.length, 4);
    assert.equal(result.correspondence.reconciled.length, 1);
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)), selected);
  } finally { await f.clean(); }
});

for (const kind of ["suffix", "cursor", "anchor", "digest", "hasMore", "requiredBytes", "supersedes", "extra", "accessor", "proxy", "toJSON", "prefixMore", "partition"] as const)
  test(`public ${kind} does not produce usable source`, async () => {
    const f = await sourceFixture();
    try {
      const memory = await f.scoped.prepareProjectionMemory(), original = f.reader.sdk.readSessionTranscriptVisibleMessageDelta;
      let invoked = 0;
      f.reader.sdk.readSessionTranscriptVisibleMessageDelta = async r => {
        const reply: any = await original(r);
        if (kind === "suffix" && r.cursor === "opaque-token-L") reply.entries[0].message.content = "wrong suffix";
        if (kind === "cursor" && r.cursor === "opaque-token-L") reply.cursor = "wrong";
        if (kind === "prefixMore" && r.maxMessages === 2) reply.hasMore = false;
        if (kind === "partition" && r.maxMessages === 2) reply.serializedBytes++;
        if (r.cursor === undefined && r.maxMessages === 128) {
          if (kind === "anchor") reply.entries[0].parentId = "wrong";
          if (kind === "digest") reply.entries[0].message.content = "wrong full payload";
          if (kind === "hasMore") reply.hasMore = true;
          if (kind === "requiredBytes") reply.requiredBytes = 2000000;
          if (kind === "supersedes") reply.entries[0].supersedesEntryId = "old";
          if (kind === "extra") reply.extra = "private";
          if (kind === "accessor") Object.defineProperty(reply, "cursor", { enumerable: true, get() { invoked++; return "bad"; } });
          if (kind === "proxy") return new Proxy(reply, { ownKeys() { invoked++; return []; } });
          if (kind === "toJSON") reply.toJSON = () => { invoked++; return {}; };
        }
        return reply;
      };
      if (kind === "anchor" || kind === "digest") assert.deepEqual(await f.scoped.prepareProjectionSource(memory), { status: "incompatible", reason: "source_mismatch" });
      else await assert.rejects(() => f.scoped.prepareProjectionSource(memory), unavailable);
      assert.equal(invoked, 0);
    } finally { await f.clean(); }
  });

for (const result of [{ kind: "missing" }, { kind: "reset", cursor: "reset-opaque", reason: "session_reset" },
  { kind: "unavailable", reason: "projection_rebuilding" }, { kind: "missing", extra: true },
  { kind: "reset", cursor: "bad", reason: "unknown" }] as const) test(`native ${JSON.stringify(result)} distinguishes positive discontinuity from unavailable`, async () => {
  const f = await sourceFixture();
  try {
    const memory = await f.scoped.prepareProjectionMemory();
    f.reader.sdk.readSessionTranscriptVisibleMessageDelta = async () => result;
    if ((result.kind === "missing" && !("extra" in result)) || result.kind === "reset" && result.reason === "session_reset") {
      assert.deepEqual(await f.scoped.prepareProjectionSource(memory), { status: "incompatible", reason: "native_discontinuity" });
    } else await assert.rejects(() => f.scoped.prepareProjectionSource(memory), unavailable);
  } finally { await f.clean(); }
});

test("native reads keep the actual callback async context and current identity guards precede every read", async () => {
  const f = await sourceFixture(), context = new AsyncLocalStorage<object>(), token = {};
  try {
    const memory = await f.scoped.prepareProjectionMemory(), original = f.reader.sdk.readSessionTranscriptVisibleMessageDelta;
    let previous = f.lookups.length;
    f.reader.sdk.readSessionTranscriptVisibleMessageDelta = async r => {
      assert.equal(context.getStore(), token);
      assert.ok(f.lookups.length > previous); previous = f.lookups.length;
      assert.deepEqual(f.lookups.at(-1), { agentId: "main", sessionKey: "agent:main:main", storePath: f.legacyStore, readConsistency: "latest" });
      return original(r);
    };
    await context.run(token, () => f.scoped.prepareProjectionSource(memory));
    const before = f.reader.calls.length;
    f.setSession("replacement");
    await assert.rejects(() => f.scoped.prepareProjectionSource(memory), unavailable);
    assert.equal(f.reader.calls.length, before);
  } finally { await f.clean(); }
});

test("unsupported saved profile refuses without loading native SDK, while saved metadata remains available", async () => {
  const f = await fixture();
  try {
    let loads = 0;
    const access = await f.attach({ loadProjectionSdk: async () => { loads++; throw Error("must not load"); } });
    const scoped = access.forProjectionScope!((await access.discoverScopes())[0]), result = await scoped.prepareSelectedProjection();
    assert.equal(result.status, "prepared"); if (result.status !== "prepared") assert.fail();
    assert.deepEqual(await scoped.revalidateSelectedProjectionSource(result.memory), { status: "incompatible", reason: "unsupported_profile" });
    assert.equal(loads, 0);
  } finally { await f.clean(); }
});

for (const actual of [true, false]) test(`only original public fence class propagates (${actual})`, async () => {
  const f = await sourceFixture();
  try {
    const error = actual ? new PublicFence("host fence") : Object.assign(Error("private diagnostic"), { name: "SessionTranscriptReadFenceError" });
    f.reader.sdk.readSessionTranscriptVisibleMessageDelta = async () => { throw error; };
    const memory = await f.scoped.prepareProjectionMemory();
    await assert.rejects(() => f.scoped.prepareProjectionSource(memory), e => actual ? e === error : e instanceof Error && e.message === "OM_PROJECTION_UNAVAILABLE");
  } finally { await f.clean(); }
});

for (const change of ["replacement", "callback", "reset", "head", "dispose"] as const) test(`${change} during issued public source read withholds output and disposal joins it`, async () => {
  const f = await sourceFixture(), entered = gate(), release = gate();
  try {
    const memory = change === "head" ? await saveSource(f) : await f.scoped.prepareProjectionMemory();
    const original = f.reader.sdk.readSessionTranscriptVisibleMessageDelta;
    // Already loaded SDK for saveSource captured its method, so use a new owner for the saved operation.
    const access = await f.attach({ loadProjectionSdk: async () => ({ ...f.reader.sdk, async readSessionTranscriptVisibleMessageDelta(r) {
      const reply = await original(r); entered.release(); await release.promise; return reply;
    } }) });
    const scoped = access.forProjectionScope!((await access.discoverScopes())[0]);
    const saved = change === "head" ? await scoped.prepareSelectedProjection() : undefined;
    const current = saved ? undefined : await scoped.prepareProjectionMemory();
    const pending = saved?.status === "prepared" ? scoped.revalidateSelectedProjectionSource(saved.memory) : scoped.prepareProjectionSource(current!);
    const rejected = assert.rejects(pending); await entered.promise;
    let disposed = false, disposing: Promise<void> | undefined;
    if (change === "replacement") f.setSession("replacement");
    if (change === "callback") f.invalidate();
    if (change === "reset") assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    if (change === "head") ok(await store.saveProjection({ ...f.native, request: await f.request("S2", (memory as PreparedSelectedProjection).selected.head) }));
    if (change === "dispose") {
      disposing = access.dispose().then(() => { disposed = true; }); await Promise.resolve();
      assert.equal(disposed, false); assert.equal(access.signal.aborted, true);
    }
    release.release(); await rejected; if (disposing) { await disposing; assert.equal(disposed, true); }
  } finally { release.release(); await f.clean(); }
});

async function saveInputs(f: Awaited<ReturnType<typeof sourceFixture>>) {
  const baseline = await f.scoped.prepareSelectedProjection(), p2 = await f.scoped.prepareProjectionMemory();
  const source = prepared(await f.scoped.prepareProjectionSource(p2));
  return { baseline, p2, source };
}

test("guarded save owns no-selection baseline, keeps complete P2 and reconstructs canonical S1 without progress changes", async () => {
  let saves = 0, readbacks = 0;
  const f = await sourceFixture({ store: s => ({ ...s,
    async saveProjection(r) { saves++; return s.saveProjection(r); },
    async readSavedProjection(r) { readbacks++; return s.readSavedProjection(r); },
  }) });
  try {
    const { baseline, p2, source } = await saveInputs(f);
    assert.deepEqual(baseline, { status: "no_selection" });
    const before = ok(await store.readProjectionState(f.native));
    const result = await f.scoped.saveProjection(source, baseline);
    assert.equal(result.status, "saved"); if (result.status !== "saved") assert.fail();
    assert.equal(saves, 1); assert.equal(readbacks, 0);
    assert.match(result.head.selectionId, /^[0-9a-f-]{36}$/);
    assert.deepEqual(ok(await store.readProjectionState(f.native)), before);
    const saved = await f.scoped.prepareSelectedProjection();
    assert.equal(saved.status, "prepared"); if (saved.status !== "prepared") assert.fail();
    assert.deepEqual(saved.memory.selected.head, result.head);
    assert.equal(saved.memory.selected.manifest.requestDigest, result.requestDigest);
    assert.deepEqual(saved.memory.rendering, p2.rendering);
    assert.equal(JSON.stringify(saved.memory.selected.manifest.source), JSON.stringify(source.source));
    assert.equal(source.source.turns.length, 1); assert.equal(f.reader.entries.length, 4);
    const input = ok(await store.prepareObserver({ ...f.native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
    ok(await store.commitObserver({ ...f.native, input, batchId: "post-save-empty-examination", records: [] }));
    const laterP2 = await f.scoped.prepareProjectionMemory();
    assert.notEqual(laterP2.state.checkpoint.current, p2.state.checkpoint.current);
    assert.deepEqual((await f.memory()).selected, saved.memory.selected);
    assert.equal(saves, 1);
    await f.access.dispose();
    const reopened = await f.attach(), scope = (await reopened.discoverScopes())[0];
    const restored = await reopened.forProjectionScope!(scope).prepareSelectedProjection();
    assert.equal(restored.status, "prepared"); if (restored.status !== "prepared") assert.fail();
    assert.deepEqual(restored.memory.selected, saved.memory.selected);
    assert.deepEqual(restored.memory.rendering, saved.memory.rendering);
  } finally { await f.clean(); }
});

test("guarded save binds exact predecessor, refuses stale baseline and accepts unrelated capture arrival", async () => {
  let saves = 0;
  const predecessors: (ProjectionHead | null)[] = [];
  const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
    saves++; predecessors.push(r.request.expectedPredecessor); return s.saveProjection(r);
  } }) });
  try {
    const initial = await saveInputs(f);
    const first = await f.scoped.saveProjection(initial.source, initial.baseline);
    assert.equal(first.status, "saved"); if (first.status !== "saved") assert.fail();
    const baseline = await f.scoped.prepareSelectedProjection();
    // Capture-only arrivals do not change the prepared P2 state or saved head.
    const extra = f.turn("capture-only"); extra.admission.entryId = "capture-only-user";
    extra.terminal.entryId = "capture-only-assistant"; extra.terminal.effectiveParentId = extra.admission.entryId;
    const consumer = f.consumer(); await consumer.commitTurn(extra); await consumer.dispose();
    const second = await f.scoped.saveProjection(initial.source, baseline);
    assert.equal(second.status, "saved"); if (second.status !== "saved") assert.fail();
    assert.deepEqual(predecessors, [null, first.head]); assert.equal(second.head.revision, "2");
    assert.deepEqual(await f.scoped.saveProjection(initial.source, baseline), { status: "unavailable", effect: "not_issued" });
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)).selected!.head, second.head); assert.equal(saves, 2);
  } finally { await f.clean(); }
});

test("guarded save retains full policy-mismatch baseline privately and replaces only its exact head", async () => {
  const f = await sourceFixture();
  try {
    ok(await store.saveProjection({ ...f.native, request: { ...await f.request("old-policy"), policyBinding: "old-policy" } }));
    const old = ok(await store.readSelectedProjection(f.native)).selected!;
    const { baseline, source } = await saveInputs(f);
    assert.deepEqual(baseline, { status: "unusable", reason: "policy_changed" });
    const result = await f.scoped.saveProjection(source, baseline);
    assert.equal(result.status, "saved");
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)).selected!.manifest.predecessor, old.head);
  } finally { await f.clean(); }
});

test("guarded save rejects cloned/foreign/S1 inputs before reads or writes and refuses a changed window", async () => {
  let saves = 0;
  const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) { saves++; return s.saveProjection(r); } }) });
  try {
    const { baseline, source } = await saveInputs(f), other = f.access.forProjectionScope!(f.scope);
    const before = f.lookups.length;
    for (const [candidate, base] of [[structuredClone(source), baseline], [{ ...source }, baseline], [source, structuredClone(baseline)]] as const) {
      assert.deepEqual(await f.scoped.saveProjection(candidate, base), { status: "unavailable", effect: "not_issued" });
    }
    assert.deepEqual(await other.saveProjection(source, baseline), { status: "unavailable", effect: "not_issued" });
    assert.equal(f.lookups.length, before); assert.equal(saves, 0);
    const result = await f.scoped.saveProjection(source, baseline); assert.equal(result.status, "saved");
    const selected = await f.scoped.prepareSelectedProjection(); assert.equal(selected.status, "prepared"); if (selected.status !== "prepared") assert.fail();
    const s1 = prepared(await f.scoped.revalidateSelectedProjectionSource(selected.memory));
    assert.deepEqual(await f.scoped.saveProjection(s1 as any, selected), { status: "unavailable", effect: "not_issued" });
    assert.equal(saves, 1);
    assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    assert.deepEqual(await f.scoped.saveProjection(source, selected), { status: "unavailable", effect: "not_issued" });
    assert.equal(saves, 1);
  } finally { await f.clean(); }
});

for (const kind of ["items", "bytes"] as const) test(`guarded save refuses complete combined ${kind} overflow before issuance`, async () => {
  let saves = 0;
  const f = await sourceFixture({ count: kind === "items" ? 128 : 126, idBytes: kind === "bytes" ? 1000 : 0,
    store: s => ({ ...s, async saveProjection(r) { saves++; return s.saveProjection(r); } }) });
  try {
    const { baseline, source } = await saveInputs(f);
    assert.equal(source.memory.state.snapshot.active.length, kind === "items" ? 128 : 126);
    if (kind === "bytes") {
      const inventory = [...source.memory.state.snapshot.active.map(({ header }) => ({ kind: header.kind, id: header.id,
        scope: f.scope, contentDigest: header.payloadDigest, classification: header.admittedClassification })),
        ...source.source.turns.map(turn => ({ kind: "source", id: turn.advancementId, scope: f.scope,
          contentDigest: turn.deliveredMessagesDigest.value, classification: { kind: "not_configured" } }))];
      assert.equal(inventory.length, 128); assert.ok(Buffer.byteLength(JSON.stringify(inventory)) > 256 * 1024);
    }
    assert.deepEqual(await f.scoped.saveProjection(source, baseline), { status: "unavailable", effect: "not_issued" });
    assert.equal(saves, 0); assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
  } finally { await f.clean(); }
});

test("guarded save permits exactly 128 combined memory/turn inputs without counting native-only suffix", async () => {
  const f = await sourceFixture({ count: 126 });
  try {
    const { baseline, source } = await saveInputs(f);
    assert.equal(source.source.turns.length, 2);
    assert.equal(f.reader.entries.length, 6);
    assert.equal((await f.scoped.saveProjection(source, baseline)).status, "saved");
  } finally { await f.clean(); }
});

for (const operation of ["save", "readback"] as const) for (const wireVersion of [2, 999])
  test(`guarded ${operation} refuses runtime wire v${wireVersion} without retrying the save`, async () => {
    let saves = 0, readbacks = 0;
    const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
      saves++;
      const reply = await s.saveProjection(r); assert.equal(reply.status, "ok");
      if (operation === "readback") throw Error("lost save reply");
      return { ...reply, wireVersion } as typeof reply;
    }, async readSavedProjection(r) {
      readbacks++;
      const reply = await s.readSavedProjection(r); assert.equal(reply.status, "ok");
      return operation === "readback" ? { ...reply, wireVersion } as typeof reply : reply;
    } }) });
    try {
      const { source, baseline } = await saveInputs(f);
      const outcome = await f.scoped.saveProjection(source, baseline);
      assert.equal(saves, 1); assert.equal(readbacks, 1);
      if (operation === "save") assert.equal(outcome.status, "saved", "invalid receipt must reconcile through exact current-version readback");
      else assert.deepEqual(outcome, { status: "unavailable", effect: "unknown" });
    } finally { await f.clean(); }
  });

for (const kind of ["lost", "refused", "unavailable", "conflict", "revoked", "superseded"] as const)
  test(`guarded save reconciles ${kind} reply once without a write retry`, async () => {
    let saves = 0, reads = 0;
    const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
      saves++;
      if (kind === "refused") return s.saveProjection({ ...r, request: { ...r.request,
        expectedPredecessor: { selectionId: "missing-predecessor", digest: "0".repeat(64), revision: "1" } } });
      await s.saveProjection(r);
      if (kind === "revoked") f.invalidate();
      if (kind === "superseded") {
        const head = ok(await s.readSelectedProjection(f.native)).selected!.head;
        ok(await s.saveProjection({ ...f.native, request: await f.request("lost-reply-successor", head) }));
      }
      throw Error("private lost reply");
    }, async readSavedProjection(r) {
      reads++;
      if (kind === "unavailable") throw Error("private unavailable readback");
      if (kind === "conflict") return s.readSavedProjection({ ...r, expectedRequestDigest: "0".repeat(64) });
      const saved = await s.readSavedProjection(r);
      if (kind !== "superseded") assert.equal(r.selectionId, ok(await s.readSelectedProjection(f.native)).selected?.head.selectionId ?? r.selectionId);
      return saved;
    } }) });
    try {
      const { source, baseline } = await saveInputs(f);
      const outcome = await f.scoped.saveProjection(source, baseline);
      assert.equal(saves, 1); assert.equal(reads, kind === "revoked" ? 0 : 1);
      if (kind === "lost") {
        assert.equal(outcome.status, "saved"); if (outcome.status !== "saved") assert.fail();
        assert.deepEqual(outcome.head, ok(await store.readSelectedProjection(f.native)).selected!.head);
      } else assert.deepEqual(outcome, { status: "unavailable", effect: kind === "refused" ? "not_saved" : kind === "superseded" ? "saved" : "unknown" });
      assert.equal(ok(await store.readSelectedProjection(f.native)).selected !== null, kind !== "refused");
    } finally { await f.clean(); }
  });

for (const change of ["callback", "disable", "head", "window", "dispose"] as const)
  test(`guarded save preserves committed evidence but withholds ${change} results and joins settlement`, async () => {
    const entered = gate(), release = gate(); let saves = 0, reads = 0;
    const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
      saves++; const reply = await s.saveProjection(r); entered.release(); await release.promise; return reply;
    }, async readSavedProjection(r) { reads++; return s.readSavedProjection(r); } }) });
    try {
      const { source, baseline } = await saveInputs(f);
      const pending = f.scoped.saveProjection(source, baseline); await entered.promise;
      let disposed = false; let disposing: Promise<void> | undefined;
      if (change === "callback") f.invalidate();
      if (change === "disable") f.cfg.plugins.entries["observational-memory"].enabled = false;
      if (change === "head") {
        const head = ok(await store.readSelectedProjection(f.native)).selected!.head;
        ok(await store.saveProjection({ ...f.native, request: await f.request("newer-head", head) }));
      }
      if (change === "window") assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
      if (change === "dispose") {
        disposing = f.access.dispose().then(() => { disposed = true; }); await Promise.resolve();
        assert.equal(disposed, false);
        assert.deepEqual(await f.scoped.saveProjection(source, baseline), { status: "unavailable", effect: "not_issued" });
      }
      release.release();
      assert.deepEqual(await pending, { status: "unavailable", effect: "saved" });
      if (disposing) { await disposing; assert.equal(disposed, true); }
      assert.equal(saves, 1); assert.equal(reads, 0);
    } finally { release.release(); await f.clean(); }
  });

test("guarded save leaves concurrent successor intact when the store CAS refuses after authorization", async () => {
  let saves = 0, reads = 0;
  const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
    saves++;
    ok(await s.saveProjection({ ...f.native, request: await f.request("concurrent-selection") }));
    return s.saveProjection(r);
  }, async readSavedProjection(r) { reads++; return s.readSavedProjection(r); } }) });
  try {
    const { source, baseline } = await saveInputs(f);
    assert.deepEqual(await f.scoped.saveProjection(source, baseline), { status: "unavailable", effect: "not_saved" });
    assert.equal(saves, 1); assert.equal(reads, 1);
    assert.equal(ok(await store.readSelectedProjection(f.native)).selected!.head.selectionId, "concurrent-selection");
  } finally { await f.clean(); }
});

for (const close of [false, true]) test(`guarded save waits for the lost-response local effect before exact readback (dispose=${close})`, async () => {
  const entered = gate(), release = gate(); let saves = 0, reads = 0, settled = false;
  const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) {
    saves++; await s.saveProjection(r); entered.release(); await release.promise; settled = true;
    throw Error("lost only after real write settles");
  }, async readSavedProjection(r) { assert.equal(settled, true); reads++; return s.readSavedProjection(r); } }) });
  try {
    const { source, baseline } = await saveInputs(f);
    const pending = f.scoped.saveProjection(source, baseline); await entered.promise;
    assert.equal(reads, 0);
    let disposed = false; const disposing = close ? f.access.dispose().then(() => { disposed = true; }) : undefined;
    await Promise.resolve(); assert.equal(disposed, false); assert.equal(reads, 0);
    release.release();
    const outcome = await pending;
    if (close) assert.deepEqual(outcome, { status: "unavailable", effect: "unknown" });
    else assert.equal(outcome.status, "saved");
    if (disposing) { await disposing; assert.equal(disposed, true); }
    assert.equal(saves, 1); assert.equal(reads, close ? 0 : 1);
  } finally { release.release(); await f.clean(); }
});

test("guarded save does not acquire authority through closed callbacks, denied labels or unsupported policy", async () => {
  let saves = 0;
  const f = await sourceFixture({ store: s => ({ ...s, async saveProjection(r) { saves++; return s.saveProjection(r); } }) });
  try {
    const { source, baseline } = await saveInputs(f);
    for (const mode of ["required", "custom"] as const) await assert.rejects(() => f.attach({ policy: { mode } }), /OM_SESSION_ACCESS_REFUSED/);
    f.invalidate();
    assert.deepEqual(await f.scoped.saveProjection(source, baseline), { status: "unavailable", effect: "not_issued" });
    assert.equal(saves, 0);
  } finally { await f.clean(); }
  const restricted = await sourceFixture({ classified: true, store: s => ({ ...s, async saveProjection() { assert.fail("no classified commit"); } }) });
  try { await assert.rejects(() => restricted.scoped.prepareProjectionMemory()); }
  finally { await restricted.clean(); }
});
