import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { coreJson, coreSnapshot, snapshotDigest } from "@efpiva/observational-memory/membership-store-wire";
import { coreHeader } from "@efpiva/observational-memory/exact-record-wire";
import { coreRecord } from "@efpiva/observational-memory/memory-record-wire";
import type { MemoryRecord, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";

type View = Pick<NativeBinding, "renderCurrentMemory" | "selectMemoryOrientation">;
const binding = loadNativeBinding(addonPath), store = binding.runtimeStore;
const refused = /^Error: OM_SESSION_ACCESS_REFUSED$/;
const tooLarge = /^Error: OM_MEMORY_ACCOUNTING_TOO_LARGE$/;
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.result; }
function immutable(value: unknown): void {
  if (!value || typeof value !== "object") return;
  assert.ok(Object.isFrozen(value)); for (const child of Object.values(value)) immutable(child);
}
async function fixture(options: {
  store?: (s: RuntimeStore) => RuntimeStore; view?: (() => Promise<View>) | null; actor?: boolean;
  count?: number; explanation?: string; emptyReflector?: boolean;
} = {}) {
  const f = await captureFixture(), consumer = f.consumer();
  let access: Awaited<ReturnType<typeof createSessionAccess>> | undefined;
  try {
    await consumer.commitTurn(f.turn());
    access = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
      loadStore: async () => options.store?.(store) ?? store,
      ...(options.view === null ? {} : { loadMemoryView: options.view ?? (async () => binding) }),
      ...(options.actor ? { assertActorInvocationCurrent() {} } : {}),
    });
    if (access.status !== "attached") assert.fail();
    const attached = access.binding, scope = (await attached.discoverScopes())[0], scoped = attached.forScope(scope);
    const native = { databasePath: attached.identity.databasePath, scope };
    let next = 0;
    async function seed(count: number, explanation: string | null = null) {
      // Large payloads each get a real admitted batch, not a forged body fixture.
      for (let remaining = count; remaining > 0;) {
        if (next) await consumer.commitTurn(f.turn(`seed-${next}`));
        const input = ok(await store.prepareObserver({ ...native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
        const size = explanation ? 1 : Math.min(64, remaining);
        const records: MemoryRecord[] = Array.from({ length: size }, () => ({ id: `o${next++}`, text: `Protected observation ${next}`, metadata: {
          sourceTime: { kind: "unix_millis", value: "9007199254740993" }, eventTime: { kind: "unknown" }, importance: "high",
          proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "fixture", explanation,
        }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }));
        ok(await store.commitObserver({ ...native, input, batchId: `observations-${next}`, records })); remaining -= size;
      }
    }
    await seed(options.count ?? 2, options.explanation);
    if ((options.count ?? 2) > 0 && !options.explanation) {
      const input = ok(await store.prepareReflector({ ...native, processingStart: "0", limit: 64, maxBytes: 2097152 })); assert.ok(input);
      ok(await store.commitReflector({ ...native, input, batchId: "reflections", records: (options.emptyReflector ? [] : input.observations.slice(0, 2)).map((o, i) => ({
        ...o.record, id: `r${i}`, derivation: { kind: "reflection", observationIds: [o.record.id] },
      })) }));
    }
    async function state() {
      const window = ok(await store.readCheckpoint(native)).start;
      const snapshot = ok(await store.readActiveMemorySnapshot({ ...native, processingStart: window }));
      return { snapshot, checkpoint: ok(await store.readCheckpoint(native)),
        stages: await Promise.all((["observer", "reflector"] as const).map(stage => store.readStageProgress({ ...native, processingStart: window, stage }))),
        memberships: await store.readMemberships({ ...native, processingStart: window, cut: snapshot.cut, headers: snapshot.active.map(p => p.header) }) };
    }
    return { ...f, access: attached, scoped, scope, native, seed, state,
      async clean() { await attached.dispose(); await consumer.dispose(); await f.clean(); } };
  } catch (error) { if (access?.status === "attached") await access.binding.dispose(); await consumer.dispose(); await f.clean(); throw error; }
}

test("complete mixed-kind accounting exceeds orientation inventory, uses exact per-header reads and is immutable/read-only", async () => {
  const reads: Parameters<RuntimeStore["readRecordBound"]>[0][] = []; let snapshots = 0, renders = 0, orientations = 0;
  const view: View = {
    async renderCurrentMemory(input) { assert.equal(this, view); renders++; return binding.renderCurrentMemory(input); },
    async selectMemoryOrientation(input) { assert.equal(this, view); orientations++; return binding.selectMemoryOrientation(input); },
  };
  const f = await fixture({ count: 64, view: async () => view, store: s => ({ ...s,
    async readActiveMemorySnapshot(r) { snapshots++; return s.readActiveMemorySnapshot(r); },
    async readRecordBound(r) { reads.push(r); return s.readRecordBound(r); },
    async readSourceBound() { assert.fail("no provenance hydration"); },
    async readSourceHeader() { assert.fail("no source lookup"); },
    async prepareObserver() { assert.fail("no source bulk hydration"); },
    async prepareReflector() { assert.fail("no record bulk hydration"); },
    async readWindowMemory() { assert.fail("no window bulk hydration"); },
  }) });
  try {
    const before = await f.state(), result = await f.scoped.prepareMemoryAccounting("0");
    assert.deepEqual(result.input.snapshot, before.snapshot); assert.equal(snapshots, 1);
    assert.equal(result.input.bodies.length, 66); assert.equal(result.rendering.selectedIds.length, 66);
    assert.deepEqual(new Set(result.rendering.selectedIds), new Set(before.snapshot.active.map(p => p.header.id)));
    assert.equal(result.orientation.selected.length, 64);
    assert.deepEqual(result.orientation.totalCounts, { observations: 64, reflections: 2 });
    assert.equal(result.orientation.omittedCounts.observations + result.orientation.omittedCounts.reflections, 2);
    assert.equal(result.orientation.purpose, "bounded_orientation"); assert.ok(!("estimatedTokens" in result.orientation));
    assert.deepEqual(result.rendering.identity, { scope: f.scope, processingStart: "0", cut: before.snapshot.cut,
      viewVersion: before.snapshot.viewVersion, snapshotDigest: snapshotDigest(before.snapshot) });
    assert.deepEqual(result.orientation.identity, result.rendering.identity);
    assert.deepEqual(reads.map(r => [r.header, r.upperRevision]), before.snapshot.active.map(p => [p.header, before.snapshot.cut]));
    assert.equal(renders, 1); assert.equal(orientations, 1); immutable(result);
    assert.deepEqual(await f.state(), before);
  } finally { await f.clean(); }
});

test("extraction orientation returns only the exact bounded whole-record selection from 66 active records", async () => {
  const f = await fixture({ count: 64, store: s => ({ ...s,
    async readSourceBound() { assert.fail("no provenance hydration"); },
    async readSourceHeader() { assert.fail("no source lookup"); },
  }) });
  try {
    const before = await f.state(), accounting = await f.scoped.prepareMemoryAccounting("0");
    assert.equal(accounting.input.bodies.length, 66);
    const orientation = await f.scoped.readOrientation("0");
    assert.equal(orientation.length, 64);
    assert.deepEqual(orientation, accounting.orientation.selected.map(({ header }) => {
      const body = accounting.input.bodies.find(b => JSON.stringify(b.header) === JSON.stringify(header)); assert.ok(body);
      const { record } = body;
      return { scope: header.scope, id: header.id, recordKind: header.kind, text: record.text, contentDigest: header.payloadDigest,
        sourceTime: record.metadata.sourceTime, eventTime: record.metadata.eventTime,
        importance: record.metadata.importance, classification: header.admittedClassification };
    }));
    assert.equal(orientation.reduce((n, record) => n + Buffer.byteLength(record.text), 0), accounting.orientation.selectedTextBytes);
    assert.ok(accounting.orientation.selectedTextBytes <= 65536);
    immutable(orientation); assert.deepEqual(await f.state(), before);
  } finally { await f.clean(); }
});

test("projection preparation captures full consistent state once, separately reads all bodies and only renders canonical memory", async () => {
  let projections = 0, renders = 0;
  const reads: Parameters<RuntimeStore["readRecordBound"]>[0][] = [];
  const view: View = {
    async renderCurrentMemory(input) { assert.equal(this, view); renders++; return binding.renderCurrentMemory(input); },
    async selectMemoryOrientation() { assert.fail("projection is not orientation"); },
  };
  const f = await fixture({ count: 65, emptyReflector: true, view: async () => view, store: s => ({ ...s,
    async readProjectionState(r) { projections++; return s.readProjectionState(r); },
    async readRecordBound(r) { reads.push(r); return s.readRecordBound(r); },
    async readActiveMemorySnapshot() { assert.fail("no second snapshot"); },
    async readSourceBound() { assert.fail("no source hydration"); },
    async readSourceHeader() { assert.fail("no source lookup"); },
    async prepareObserver() { assert.fail("no source bulk hydration"); },
    async prepareReflector() { assert.fail("no record bulk hydration"); },
    async readWindowMemory() { assert.fail("no orientation subset"); },
  }) });
  try {
    // An independent successful empty examination must not be mistaken for no progress.
    const before = await f.state(), state = ok(await store.readProjectionState(f.native));
    const result = await f.scoped.prepareProjectionMemory();
    assert.deepEqual(result.state, state); assert.equal(result.input.snapshot, result.state.snapshot);
    assert.equal(result.state.reflector.lastBatchId, "reflections"); assert.deepEqual(result.state.reflector.lastResult?.recordIds, []);
    assert.equal(result.input.bodies.length, 65); assert.equal(result.rendering.selectedIds.length, 65);
    assert.deepEqual(reads.map(r => [r.header, r.upperRevision, r.maxBytes]), state.snapshot.active.map(p => [p.header, state.snapshot.cut, 2097152]));
    const canonical = await binding.renderCurrentMemory(result.input); assert.equal(canonical.status, "rendered");
    if (canonical.status === "rendered") assert.deepEqual(result.rendering, canonical.result);
    assert.equal(projections, 1); assert.equal(renders, 1); assert.deepEqual(Object.keys(result).sort(), ["input", "rendering", "state"]);
    immutable(result); assert.deepEqual(await f.state(), before);
  } finally { await f.clean(); }
});

test("empty accounting and retained pre-reset accounting stay separate and do not write progress", async () => {
  const empty = await fixture({ count: 0 });
  try {
    const before = await empty.state(), result = await empty.scoped.prepareMemoryAccounting("0");
    assert.deepEqual(result.rendering.selectedIds, []); assert.deepEqual(result.input.bodies, []);
    assert.deepEqual(result.orientation.totalCounts, { observations: 0, reflections: 0 });
    assert.deepEqual(await empty.state(), before);
  } finally { await empty.clean(); }
  const f = await fixture();
  try {
    const old = await f.scoped.prepareMemoryAccounting("0");
    assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    const before = await f.state(), retained = await f.scoped.prepareMemoryAccounting("0");
    assert.deepEqual(retained, old);
    const current = await f.scoped.prepareMemoryAccounting(before.checkpoint.start);
    assert.deepEqual(current.input.snapshot, before.snapshot); assert.deepEqual(current.input.bodies, []);
    assert.deepEqual(current.rendering.selectedIds, []); assert.deepEqual(await f.state(), before);
  } finally { await f.clean(); }
});

for (const mode of ["accounting", "projection"] as const) test(`${mode} actor/missing loader/malformed window and native operation shape refuse before protected effects`, async () => {
  for (const variant of ["actor", "missing", "malformed", "shape", "loader_failure"] as const) {
    if (mode === "projection" && variant === "malformed") continue;
    let reads = 0, loads = 0;
    const f = await fixture({ actor: variant === "actor", view: variant === "missing" ? null : async () => {
      loads++; if (variant === "loader_failure") throw new Error("protected loader diagnostic");
      return variant === "shape" ? {} as View : binding;
    }, store: s => ({ ...s,
      async readCheckpoint(r) { reads++; return s.readCheckpoint(r); },
      async readProjectionState(r) { reads++; return s.readProjectionState(r); },
      async readActiveMemorySnapshot(r) { reads++; return s.readActiveMemorySnapshot(r); },
      async readRecordBound(r) { reads++; return s.readRecordBound(r); },
    }) });
    try {
      for (const value of variant === "malformed" ? ["01", "-1", "9223372036854775808", {} as string] : ["0"]) {
        await assert.rejects(() => mode === "projection" ? f.scoped.prepareProjectionMemory() : f.scoped.prepareMemoryAccounting(value), refused);
      }
      assert.equal(reads, 0); assert.equal(loads, ["shape", "loader_failure"].includes(variant) ? 1 : 0);
      assert.equal(f.access.signal.aborted, false, "one refused operation does not close access");
    } finally { await f.clean(); }
  }
});

for (const mode of ["accounting", "projection"] as const) test(`${mode} restricted snapshot header denies before its body and does not inherit empty metadata permission`, async () => {
  let bodies = 0;
  const f = await fixture({ store: s => ({ ...s,
    async readProjectionState(r) {
      const reply = await s.readProjectionState(r); if (reply.status !== "ok") return reply;
      const value = structuredClone(reply.result);
      (value.snapshot.active[1].header as any).admittedClassification = { kind: "classified", catalogId: "restricted", labelIds: ["private"], basis: "inherited", explanation: null };
      return { ...reply, result: value };
    },
    async readActiveMemorySnapshot(r) {
      const reply = await s.readActiveMemorySnapshot(r); if (reply.status !== "ok") return reply;
      const value = structuredClone(reply.result);
      (value.active[1].header as any).admittedClassification = { kind: "classified", catalogId: "restricted", labelIds: ["private"], basis: "inherited", explanation: null };
      return { ...reply, result: value };
    },
    async readRecordBound(r) { bodies++; return s.readRecordBound(r); },
  }) });
  try { await assert.rejects(() => mode === "projection" ? f.scoped.prepareProjectionMemory() : f.scoped.prepareMemoryAccounting("0"), /^Error: OM_RECALL_DENIED$/); assert.equal(bodies, 1); }
  finally { await f.clean(); }
});

for (const mode of ["accounting", "projection"] as const)
for (const variant of ["missing", "mismatched", "digest", "malformed", "unreadable", "oversized"] as const) test(`${mode} ${variant} body refuses the complete view and stops remaining reads`, async () => {
  let reads = 0, renders = 0;
  const f = await fixture({ view: async () => ({ ...binding, async renderCurrentMemory(input) { renders++; return binding.renderCurrentMemory(input); } }),
    store: s => ({ ...s, async readRecordBound(r) {
      reads++; if (variant === "unreadable") throw new Error("protected body diagnostic");
      const reply = await s.readRecordBound(r); if (reply.status !== "ok" || !reply.result) return reply;
      if (variant === "missing") return { ...reply, result: null };
      const body = structuredClone(reply.result);
      if (variant === "mismatched") (body.header as any).id = "wrong";
      else if (variant === "digest") (body.record as any).text = "wrong digest";
      else if (variant === "oversized") (body.record as any).text = "x".repeat(2097153);
      else (body.record as any).text = { malformed: true };
      return { ...reply, result: body };
    } }) });
  try { await assert.rejects(() => mode === "projection" ? f.scoped.prepareProjectionMemory() : f.scoped.prepareMemoryAccounting("0"), refused); assert.equal(reads, 1); assert.equal(renders, 0); }
  finally { await f.clean(); }
});

for (const mode of ["accounting", "projection"] as const) test(`${mode} incremental canonical aggregate budget stops at the crossing record without issuing remaining reads`, async () => {
  let reads = 0, renders = 0;
  const f = await fixture({ count: 23, explanation: "x".repeat(400000),
    view: async () => ({ ...binding, async renderCurrentMemory(input) { renders++; return binding.renderCurrentMemory(input); } }),
    store: s => ({ ...s, async readRecordBound(r) { reads++; return s.readRecordBound(r); } }) });
  try {
    const snapshot = ok(await store.readActiveMemorySnapshot({ ...f.native, processingStart: "0" }));
    let used = Buffer.byteLength(coreJson({ snapshot: coreSnapshot(snapshot), bodies: [] })), crossing = 0;
    for (const p of snapshot.active) {
      const body = ok(await store.readRecordBound({ ...f.native, header: p.header, upperRevision: snapshot.cut, maxBytes: 2097152 })); assert.ok(body);
      used += Buffer.byteLength(coreJson({ header: coreHeader(body.header), record: coreRecord(body.record) })) + Number(crossing > 0); crossing++;
      if (used > 8388608) break;
    }
    assert.ok(crossing < snapshot.active.length);
    await assert.rejects(() => mode === "projection" ? f.scoped.prepareProjectionMemory() : f.scoped.prepareMemoryAccounting("0"), tooLarge);
    assert.equal(reads, crossing); assert.equal(renders, 0);
  } finally { await f.clean(); }
});

for (const operation of ["loader", "body", "render", "orientation"] as const) test(`${operation} invalidation withholds the result and disposal joins the issued operation`, async () => {
  const entered = gate(), release = gate(); let bodyReads = 0;
  const view: View = {
    async renderCurrentMemory(input) { const result = binding.renderCurrentMemory(input); if (operation === "render") { entered.release(); await release.promise; } return result; },
    async selectMemoryOrientation(input) { const result = binding.selectMemoryOrientation(input); if (operation === "orientation") { entered.release(); await release.promise; } return result; },
  };
  const f = await fixture({ view: async () => { if (operation === "loader") { entered.release(); await release.promise; } return view; },
    store: s => ({ ...s, async readRecordBound(r) { bodyReads++; const result = s.readRecordBound(r);
      if (operation === "body") { entered.release(); await release.promise; } return result;
    } }) });
  try {
    const pending = f.scoped.prepareMemoryAccounting("0"), rejected = assert.rejects(pending, refused);
    await entered.promise; f.controller.abort();
    let disposed = false; const disposing = f.access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    await assert.rejects(() => f.scoped.prepareMemoryAccounting("0"), refused);
    release.release(); await rejected; await disposing; assert.equal(disposed, true);
    if (operation === "loader") assert.equal(bodyReads, 0);
    if (operation === "body") assert.equal(bodyReads, 1);
  } finally { release.release(); await f.clean(); }
});

for (const change of ["addition", "reset"] as const) test(`${change} while rendering cannot mutate or refresh the captured cut`, async () => {
  const entered = gate(), release = gate(); let calls = 0;
  const f = await fixture({ view: async () => ({ ...binding, async renderCurrentMemory(input) {
    const result = binding.renderCurrentMemory(input); if (++calls === 1) { entered.release(); await release.promise; } return result;
  } }) });
  try {
    const before = await f.state(), pending = f.scoped.prepareMemoryAccounting("0");
    await entered.promise;
    if (change === "addition") await f.seed(1);
    else assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    release.release();
    const captured = await pending;
    assert.deepEqual(captured.input.snapshot, before.snapshot);
    assert.equal(captured.rendering.identity.cut, before.snapshot.cut);
    const later = await f.scoped.prepareMemoryAccounting((await f.scoped.readCheckpoint()).start);
    if (change === "addition") assert.notEqual(later.input.snapshot.cut, captured.input.snapshot.cut);
    else {
      assert.equal(later.input.snapshot.cut, captured.input.snapshot.cut, "reset does not manufacture an admission revision");
      assert.notEqual(later.input.snapshot.processingStart, captured.input.snapshot.processingStart);
    }
    assert.equal(later.input.bodies.length, change === "addition" ? captured.input.bodies.length + 1 : 0);
    assert.equal(calls, 2, "no hidden retry"); immutable(captured);
  } finally { release.release(); await f.clean(); }
});

test("projection revalidates and owns strict scope/window/frontier/cut metadata before any body read", async () => {
  const mutations: ((reply: any) => void)[] = [
    r => { r.result = null; }, r => { delete r.result.reflector; },
    r => { r.scope.sessionId = "foreign"; }, r => { r.result.snapshot.scope.sessionId = "foreign"; },
    r => { r.result.snapshot.processingStart = "99"; }, r => { r.result.observer.processingStart = "99"; },
    r => { r.result.reflector.processingStart = "99"; }, r => { r.result.observer.cursor.capturedRevision = "0"; },
    r => { r.result.snapshot.cut = "0"; }, r => { r.result.checkpoint.current = "0"; },
    r => { r.result.extra = "x".repeat(8388608); },
  ];
  // Every exact scope dimension is rechecked even for an injected typed dependency.
  for (const key of ["hostNamespace", "persistenceDomain", "agentId", "nativeStoreId", "sessionKey", "sessionId", "lineageId", "nativeGeneration", "pluginScopeEpoch"]) {
    mutations.push(r => { r.result.scope[key] = "foreign"; });
  }
  for (const mutate of mutations) {
    let bodies = 0;
    const f = await fixture({ store: s => ({ ...s,
      async readProjectionState(r) { const reply = structuredClone(await s.readProjectionState(r)); mutate(reply); return reply; },
      async readRecordBound(r) { bodies++; return s.readRecordBound(r); },
    }) });
    try { await assert.rejects(() => f.scoped.prepareProjectionMemory(), refused, String(mutate)); assert.equal(bodies, 0); }
    finally { await f.clean(); }
  }
  let bodies = 0;
  const f = await fixture({ store: s => ({ ...s,
    async readProjectionState() { return { wireVersion: 3, status: "error", code: "TOO_LARGE" }; },
    async readRecordBound(r) { bodies++; return s.readRecordBound(r); },
  }) });
  try { await assert.rejects(() => f.scoped.prepareProjectionMemory(), tooLarge); assert.equal(bodies, 0); }
  finally { await f.clean(); }
});

for (const change of ["addition", "reset"] as const) test(`projection ${change} between metadata and body reads retains the original owned evidence without retry`, async () => {
  const entered = gate(), release = gate(); let bodyReads = 0, projections = 0, metadata: any;
  const f = await fixture({ store: s => ({ ...s,
    async readProjectionState(r) { projections++; const reply = structuredClone(await s.readProjectionState(r)); if (reply.status === "ok") metadata = reply.result; return reply; },
    async readRecordBound(r) { if (++bodyReads === 1) { entered.release(); await release.promise; } return s.readRecordBound(r); },
  }) });
  try {
    const before = ok(await store.readProjectionState(f.native)), pending = f.scoped.prepareProjectionMemory();
    await entered.promise;
    // The dependency's mutable objects may change after return, not the owned evidence.
    metadata.snapshot.active.length = 0; metadata.observer.cursor.capturedRevision = "0";
    if (change === "addition") await f.seed(1);
    else assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    release.release();
    const result = await pending, saved = JSON.stringify(result);
    assert.deepEqual(result.state, before); assert.equal(result.input.snapshot, result.state.snapshot);
    assert.equal(result.input.bodies.length, before.snapshot.active.length);
    assert.equal(result.rendering.identity.cut, before.snapshot.cut); assert.equal(projections, 1);
    const later = await f.scoped.prepareProjectionMemory();
    assert.equal(projections, 2); assert.equal(JSON.stringify(result), saved); immutable(result);
    assert.equal(later.input.bodies.length, change === "addition" ? result.input.bodies.length + 1 : 0);
    if (change === "addition") assert.notEqual(later.state.snapshot.cut, before.snapshot.cut);
    else {
      assert.notEqual(later.state.checkpoint.start, before.checkpoint.start);
      assert.deepEqual(ok(await store.readActiveMemorySnapshot({ ...f.native, processingStart: "0" })), before.snapshot);
      for (const body of result.input.bodies) assert.ok(ok(await store.readRecordBound({ ...f.native, header: body.header, upperRevision: before.snapshot.cut, maxBytes: 2097152 })));
    }
  } finally { release.release(); await f.clean(); }
});

for (const invalidation of ["close", "deletion"] as const) test(`projection ${invalidation} during an issued body read withholds the bundle and dispose joins`, async () => {
  const entered = gate(), release = gate(); let bodies = 0;
  const f = await fixture({ store: s => ({ ...s, async readRecordBound(r) {
    bodies++; const result = await s.readRecordBound(r); entered.release(); await release.promise; return result;
  } }) });
  try {
    const pending = f.scoped.prepareProjectionMemory(), rejected = assert.rejects(pending, refused);
    await entered.promise;
    if (invalidation === "deletion") {
      ok(await store.retire(f.native));
      await assert.rejects(() => f.scoped.readCheckpoint(), refused);
      assert.equal(f.access.signal.aborted, true);
    } else f.access.close();
    let disposed = false;
    const disposing = f.access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    release.release(); await rejected; await disposing;
    assert.equal(disposed, true); assert.equal(bodies, 1);
  } finally { release.release(); await f.clean(); }
});

test("snapshot size exhaustion maps to accounting too-large; malformed snapshots still refuse without bodies", async () => {
  for (const variant of ["too_large", "malformed"] as const) {
    let bodies = 0;
    const f = await fixture({ store: s => ({ ...s,
      async readActiveMemorySnapshot(r) {
        if (variant === "too_large") return { wireVersion: 3, status: "error", code: "TOO_LARGE" };
        const reply = await s.readActiveMemorySnapshot(r); if (reply.status !== "ok") return reply;
        return { ...reply, result: { ...reply.result, processingStart: "99" } };
      },
      async readRecordBound(r) { bodies++; return s.readRecordBound(r); },
    }) });
    try {
      await assert.rejects(() => f.scoped.prepareMemoryAccounting("0"), variant === "too_large" ? tooLarge : refused);
      assert.equal(bodies, 0); assert.equal(f.access.signal.aborted, false);
    } finally { await f.clean(); }
  }
});

for (const mode of ["accounting", "projection"] as const) test(`${mode} renderer refusal withholds memory and does not try orientation, even when orientation could fit`, async () => {
  for (const code of ["CANNOT_FIT", "INVALID_REPLY"] as const) {
    let selected = 0;
    const f = await fixture({ view: async () => ({
      async renderCurrentMemory(input) { assert.equal((await binding.renderCurrentMemory(input)).status, "rendered"); return { wireVersion: 1, status: "error", code }; },
      async selectMemoryOrientation(input) { selected++; return binding.selectMemoryOrientation(input); },
    }) });
    try { await assert.rejects(() => mode === "projection" ? f.scoped.prepareProjectionMemory() : f.scoped.prepareMemoryAccounting("0"), code === "CANNOT_FIT" ? tooLarge : refused); assert.equal(selected, 0); }
    finally { await f.clean(); }
  }
});
