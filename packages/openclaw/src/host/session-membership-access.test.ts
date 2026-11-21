import assert from "node:assert/strict";
import { test } from "node:test";
import type { ActiveMemorySnapshot, MemoryRecord, RecordHeader, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { actualStore, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";

function ok<T>(reply: RuntimeResult<T>): T {
  assert.equal(reply.status, "ok"); if (reply.status !== "ok") assert.fail(); return reply.result;
}
const refused = /^Error: OM_SESSION_ACCESS_REFUSED$/;
async function fixture(override: (store: RuntimeStore) => RuntimeStore = s => s, actor = false, count = 2) {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); await c.dispose();
    const store = actualStore();
    const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => override(store),
      ...(actor ? { assertActorInvocationCurrent: () => {} } : {}),
    });
    assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
    const access = attached.binding, scope = (await access.discoverScopes())[0], scoped = access.forScope(scope);
    const native = { databasePath: access.identity.databasePath, scope };
    const input = ok(await store.prepareObserver({ ...native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
    const records: MemoryRecord[] = Array.from({ length: count }, (_, i) => ({ id: `o${i}`, text: `Protected observation ${i}`, metadata: {
      sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
      proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "fixture", explanation: null,
    }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }));
    ok(await store.commitObserver({ ...native, input, batchId: "observations", records }));
    const reflector = ok(await store.prepareReflector({ ...native, processingStart: "0", limit: 64, maxBytes: 2097152 })); assert.ok(reflector);
    ok(await store.commitReflector({ ...native, input: reflector, batchId: "reflections", records: records.slice(0, 2).map((r, i) => ({
      ...r, id: `r${i}`, derivation: { kind: "reflection", observationIds: [r.id] },
    })) }));
    const snapshot = ok(await store.readActiveMemorySnapshot({ ...native, processingStart: "0" }));
    return { ...f, access, scoped, scope, store, native, snapshot, async clean() { await access.dispose(); await f.clean(); } };
  } catch (error) { await f.clean(); throw error; }
}
function request(snapshot: ActiveMemorySnapshot) {
  return { processingStart: snapshot.processingStart, cut: snapshot.cut, headers: snapshot.active.map(r => r.header) };
}
function immutable(value: unknown): void {
  if (!value || typeof value !== "object") return;
  assert.ok(Object.isFrozen(value)); for (const child of Object.values(value)) immutable(child);
}

test("background membership access returns complete mixed-kind immutable metadata without body hydration; reset retains truthful archive views", async () => {
  const effects: string[] = [];
  const f = await fixture(store => ({ ...store,
    async readActiveMemorySnapshot(r) { effects.push("snapshot"); return store.readActiveMemorySnapshot(r); },
    async readMemberships(r) { effects.push("memberships"); return store.readMemberships(r); },
    async readRecordBound() { assert.fail("metadata must not hydrate record bodies"); },
    async readSourceBound() { assert.fail("metadata must not hydrate source bodies"); },
    async prepareObserver() { assert.fail("metadata must not prepare source bodies"); },
    async prepareReflector() { assert.fail("metadata must not prepare record bodies"); },
    async readWindowMemory() { assert.fail("metadata must not read window bodies"); },
  }), false, 64);
  try {
    const snapshot = await f.scoped.readActiveMemorySnapshot("0");
    assert.deepEqual(snapshot, f.snapshot); assert.equal(snapshot.active.length, 66);
    assert.deepEqual(new Set(snapshot.active.map(r => r.header.kind)), new Set(["observation", "reflection"]));
    const memberships = await f.scoped.readMemoryMemberships(request(snapshot));
    assert.deepEqual(memberships.map(m => m.record), snapshot.active); assert.ok(memberships.every(m => m.state === "active" && m.event === null));
    immutable(snapshot); immutable(memberships);
    assert.deepEqual(await f.scoped.readMemoryMemberships({ processingStart: "0", cut: snapshot.cut, headers: [] }), []);
    assert.equal("guard" in f.scoped, false); assert.equal("guard" in snapshot, false);
    assert.equal((await f.store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    assert.deepEqual(await f.scoped.readActiveMemorySnapshot("0"), snapshot);
    const current = await f.scoped.readActiveMemorySnapshot((await f.scoped.readCheckpoint()).start);
    assert.deepEqual(current.active, []);
    const archive = await f.scoped.readMemoryMemberships({ ...request(snapshot), processingStart: current.processingStart, cut: current.cut });
    assert.ok(archive.every(m => m.state === "archived_by_reset"));
    assert.deepEqual(archive.map(m => m.record), snapshot.active);
    assert.deepEqual(effects, ["snapshot", "memberships", "memberships", "snapshot", "snapshot", "memberships"]);
  } finally { await f.clean(); }
});

test("membership input scope/window/cut/duplicates and actor binding refuse before any authority or metadata effect", async () => {
  let effects = 0;
  const wrap = (store: RuntimeStore): RuntimeStore => ({ ...store,
    async readCheckpoint(r) { effects++; return store.readCheckpoint(r); },
    async readActiveMemorySnapshot(r) { effects++; return store.readActiveMemorySnapshot(r); },
    async readMemberships(r) { effects++; return store.readMemberships(r); },
  });
  const f = await fixture(wrap);
  try {
    const valid = request(f.snapshot), header = valid.headers[0];
    const bad = [
      { ...valid, scope: f.scope }, { ...valid, databasePath: f.native.databasePath }, { ...valid, extra: true },
      { ...valid, processingStart: "01" }, { ...valid, cut: "-1" }, { ...valid, processingStart: "9", cut: "0" },
      { ...valid, headers: [header, header] }, { ...valid, headers: Array(129).fill(header) },
      { ...valid, headers: [{ ...header, scope: { ...header.scope, sessionId: "foreign" } }] },
      { ...valid, headers: [{ ...header, extra: true }] },
    ];
    for (const value of bad) await assert.rejects(() => f.scoped.readMemoryMemberships(value), refused);
    for (const value of ["01", "-1", "9223372036854775808", { processingStart: "0", scope: f.scope }]) {
      await assert.rejects(() => f.scoped.readActiveMemorySnapshot(value as string), refused);
    }
    assert.equal(effects, 0);
  } finally { await f.clean(); }
  const actor = await fixture(wrap, true);
  try {
    await assert.rejects(() => actor.scoped.readActiveMemorySnapshot("0"), refused);
    await assert.rejects(() => actor.scoped.readMemoryMemberships(request(actor.snapshot)), refused);
    assert.equal(effects, 0);
  } finally { await actor.clean(); }
});

test("restrictive exact-header classification denies membership lookup before protected lookup or body hydration", async () => {
  let lookups = 0, bodies = 0;
  const f = await fixture(store => ({ ...store,
    async readMemberships(r) { lookups++; return store.readMemberships(r); },
    async readRecordBound(r) { bodies++; return store.readRecordBound(r); },
  }));
  try {
    const valid = request(f.snapshot), restricted: RecordHeader = { ...valid.headers[0], admittedClassification: {
      kind: "classified", catalogId: "restricted", labelIds: ["private"], basis: "inherited", explanation: null,
    } };
    await assert.rejects(() => f.scoped.readMemoryMemberships({ ...valid, headers: [restricted] }), /^Error: OM_RECALL_DENIED$/);
    assert.equal(lookups, 0); assert.equal(bodies, 0);
  } finally { await f.clean(); }
});

test("membership request is owned before a held authority await", async () => {
  const entered = gate(), release = gate(); let seen: unknown;
  const f = await fixture(store => ({ ...store,
    async readCheckpoint(r) { entered.release(); await release.promise; return store.readCheckpoint(r); },
    async readMemberships(r) { seen = r; return store.readMemberships(r); },
  }));
  try {
    const mutable = structuredClone(request(f.snapshot)), original = structuredClone(mutable);
    const pending = f.scoped.readMemoryMemberships(mutable);
    await entered.promise;
    mutable.processingStart = "99"; mutable.cut = "99";
    (mutable.headers[0] as any).scope.sessionId = "foreign";
    (mutable.headers[0] as any).id = "mutation"; mutable.headers.length = 0;
    release.release();
    const result = await pending;
    assert.deepEqual(seen, { ...f.native, ...original });
    assert.deepEqual(result.map(m => m.record), f.snapshot.active);
  } finally { release.release(); await f.clean(); }
});

for (const operation of ["snapshot", "memberships"] as const) test(`${operation} invalidation withholds an issued native read and disposal joins it`, async () => {
  const entered = gate(), release = gate();
  const f = await fixture(store => ({ ...store,
    async readActiveMemorySnapshot(r) { const result = store.readActiveMemorySnapshot(r); entered.release(); await release.promise; return result; },
    async readMemberships(r) { const result = store.readMemberships(r); entered.release(); await release.promise; return result; },
  }));
  try {
    const pending = operation === "snapshot" ? f.scoped.readActiveMemorySnapshot("0") : f.scoped.readMemoryMemberships(request(f.snapshot));
    const rejected = assert.rejects(pending, refused);
    await entered.promise; f.controller.abort();
    let disposed = false; const disposing = f.access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    release.release(); await rejected; await disposing; assert.equal(disposed, true);
  } finally { release.release(); await f.clean(); }
});

test("membership reply validation and retired scopes fail closed with fixed refusal errors", async () => {
  let invalid = true, diagnostic = false, lookups = 0;
  const f = await fixture(store => ({ ...store,
    async readActiveMemorySnapshot(r) {
      if (diagnostic) throw new Error("protected native diagnostic");
      const reply = await store.readActiveMemorySnapshot(r);
      return invalid && reply.status === "ok" ? { ...reply, result: { ...reply.result, processingStart: "99" } } : reply;
    },
    async readMemberships(r) {
      lookups++; if (diagnostic) throw new Error("protected native diagnostic");
      const reply = await store.readMemberships(r); return invalid && reply.status === "ok" ? { ...reply, result: [] } : reply;
    },
  }));
  try {
    await assert.rejects(() => f.scoped.readActiveMemorySnapshot("0"), refused);
    await assert.rejects(() => f.scoped.readMemoryMemberships(request(f.snapshot)), refused);
    invalid = false; diagnostic = true;
    await assert.rejects(() => f.scoped.readActiveMemorySnapshot("0"), refused);
    await assert.rejects(() => f.scoped.readMemoryMemberships(request(f.snapshot)), refused);
    diagnostic = false;
    assert.equal((await f.store.retireLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    await assert.rejects(() => f.scoped.readMemoryMemberships(request(f.snapshot)), refused);
    assert.equal(lookups, 2); assert.equal(f.access.signal.aborted, true);
  } finally { await f.clean(); }
});
