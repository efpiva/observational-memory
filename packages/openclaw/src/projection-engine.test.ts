import assert from "node:assert/strict";
import { test } from "node:test";
import { writeFile } from "node:fs/promises";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { RuntimeResult, RuntimeStore, CapturedTurn } from "@efpiva/observational-memory/runtime-store";
import { createSessionAccess } from "./host/session-access.ts";
import { createAcceptedCapture } from "./host/accepted-capture.ts";
import { captureFixture, addonPath, target, gate } from "./host/capture-test-fixture.ts";
import { createProjectionEngineManager } from "./projection-engine.ts";
import type { ProjectionNativeRead } from "./host/projection-native-source.ts";
import { projectionAssemblyEstimate, projectionCarrier } from "./host/projection-content.ts";
const binding = loadNativeBinding(addonPath), store = binding.runtimeStore;
const active = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
class PublicFence extends Error {}

async function beforeDeadline<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`deadline: ${label}`)), 2000);
    })]);
  } finally { clearTimeout(timer); }
}

for (const branch of ["source", "worker"] as const)
  for (const close of ["exact", "key", "engine", "manager"] as const)
    for (const result of ["fulfillment", "rejection"] as const)
      test(`PRJ-001 ${branch} ${close} invalidation joins local effects, not held native ${result}`, async () => {
        const f = await captureFixture(), entered = gate(), release = gate();
        let storeLoads = 0, sdkLoads = 0, nativeSettled = false;
        const nativeResult = { ok: true, compacted: false, reason: "native fallback" }, nativeError = new Error("native rejection");
        const activation = branch === "source" ? active : { agentId: "om-worker", sessionKey: "agent:om-worker:dedicated", sessionId: "helper" };
        const params = { ...activation, abortSignal: new AbortController().signal, runtimeContext: { ...activation } };
        const manager = createProjectionEngineManager({ host: f.host, config: f.config, environment: target,
          binding, loadStore: async () => { storeLoads++; return store; },
          loadMemoryPromptSdk: async () => assert.fail("no compaction guidance"),
          loadProjectionSdk: async () => assert.fail("no archive/source SDK"),
          loadSdk: async () => { sdkLoads++; return { ...f.sdk, async delegateCompactionToRuntime(p) {
            assert.equal(p, params); assert.equal((p as typeof params).runtimeContext, params.runtimeContext);
            assert.equal((p as typeof params).abortSignal, params.abortSignal);
            entered.release(); await release.promise; nativeSettled = true;
            if (result === "rejection") throw nativeError;
            return nativeResult;
          } }; },
        });
        const engine = manager.createEngine(), pending = engine.compact(params);
        // Observe native rejection before any closure, without orphaning an assertion on a failed deadline.
        const outcome = pending.then(value => ({ value, error: undefined }), error => ({ value: undefined, error }));
        let closing: Promise<void> | undefined;
        try {
          await beforeDeadline(entered.promise, "native handoff");
          assert.equal(storeLoads, 0, "absent archive/worker never loads OM store");
          if (branch === "worker") { assert.equal(f.lookups.length, 0); assert.equal(sdkLoads, 1); }
          closing = close === "exact" ? manager.invalidate(activation) : close === "key" ? manager.invalidateKey(activation.sessionKey)
            : close === "engine" ? engine.dispose() : manager.dispose();
          await beforeDeadline(closing, `${close} invalidation while native is held`);
          assert.equal(nativeSettled, false, "join finishes causally before native release");
          assert.equal(params.abortSignal.aborted, false, "native inference retains its original abort authority");
        } finally {
          release.release();
          try { await Promise.all([outcome, closing]); } finally { await manager.dispose(); await f.clean(); }
        }
        const settled = await outcome;
        assert.equal(settled.value, undefined);
        assert.match(String(settled.error), /^Error: OM_PROJECTION_UNAVAILABLE$/);
      });

for (const branch of ["source", "worker"] as const)
  for (const result of ["fulfillment", "rejection"] as const)
    test(`PRJ-001 live ${branch} preserves original native ${result}`, async () => {
      const f = await captureFixture(), nativeResult = { ok: true, compacted: false }, nativeError = new PublicFence("native error");
      const params = { ...active, ...(branch === "worker" ? { sessionKey: "agent:om-worker:dedicated" } : {}),
        abortSignal: new AbortController().signal, runtimeContext: { caller: true } };
      const manager = createProjectionEngineManager({ host: f.host, config: f.config, environment: target, binding,
        loadStore: async () => assert.fail("no store"), loadSdk: async () => ({ ...f.sdk, async delegateCompactionToRuntime(p) {
          assert.equal(p, params);
          if (result === "rejection") throw nativeError;
          return nativeResult;
        } }),
      });
      try {
        const pending = manager.createEngine().compact(params);
        if (result === "rejection") await assert.rejects(pending, error => error === nativeError);
        else assert.equal(await pending, nativeResult);
      } finally { await manager.dispose(); await f.clean(); }
    });

for (const wait of ["authority", "sdk"] as const) test(`PRJ-001 disposal still joins final fallback ${wait} before handoff`, async () => {
  const f = await captureFixture(), entered = gate(), release = gate();
  let lookups = 0, delegates = 0, closing: Promise<void> | undefined;
  const manager = createProjectionEngineManager({ host: { ...f.host, async getSessionEntryAsync(p) {
    if (++lookups === 2 && wait === "authority") { entered.release(); await release.promise; }
    return f.host.getSessionEntryAsync(p);
  } }, config: f.config, environment: target, binding,
    loadStore: async () => assert.fail("absent archive"), loadSdk: async () => {
      // activation, attachment, then final native SDK load after fallback authority.
      if (lookups === 2 && wait === "sdk") { entered.release(); await release.promise; }
      return { ...f.sdk, async delegateCompactionToRuntime() { delegates++; return {}; } };
    },
  });
  const pending = manager.createEngine().compact(active), outcome = pending.then(() => assert.fail("closed callback"), error => error);
  try {
    await beforeDeadline(entered.promise, `final ${wait} issued`);
    let joined = false; closing = manager.dispose().then(() => { joined = true; });
    // An event-loop turn is a negative witness only; successful joins below use causal gates.
    await new Promise<void>(resolve => setImmediate(resolve));
    assert.equal(joined, false, "pre-handoff local work remains owned");
  } finally {
    release.release();
    try { await beforeDeadline(Promise.all([outcome, closing]), "released local settlement"); }
    finally { await manager.dispose(); await f.clean(); }
  }
  assert.match(String(await outcome), /^Error: OM_PROJECTION_UNAVAILABLE$/);
  assert.equal(delegates, 0);
});

for (const existing of [false, true]) test(`ALPHA-FALLBACK-001 exact configured logical locator existing=${existing} delegates without an archive`, async () => {
  const f = await captureFixture(); let delegates = 0;
  if (existing) await writeFile(f.legacyStore, "synthetic logical locator", { mode: 0o600 });
  const params = { ...active, sessionTarget: { ...active, storePath: f.legacyStore }, abortSignal: new AbortController().signal, runtimeContext: { ...active } };
  const nativeResult = { ok: true, compacted: false, reason: "no eligible range" };
  const manager = createProjectionEngineManager({ host: f.host, config: f.config, environment: target, binding,
    loadStore: async () => assert.fail("fresh fallback must not require OM archive"),
    loadSdk: async () => ({ ...f.sdk, async delegateCompactionToRuntime(p) {
      delegates++; assert.equal(p, params); assert.equal((p as typeof params).runtimeContext, params.runtimeContext);
      assert.equal((p as typeof params).abortSignal, params.abortSignal); return nativeResult;
    } }),
  });
  try { assert.equal(await manager.createEngine().compact(params), nativeResult); assert.equal(delegates, 1); }
  finally { await manager.dispose(); await f.clean(); }
});
for (const path of ["absent", "foreign", "logical-dot", "physical"] as const)
  test(`ALPHA-FALLBACK-001 distinct ${path} path retains physical association checks`, async () => {
    const f = await captureFixture(); let delegates = 0;
    const storePath = path === "physical" ? f.nativeStore : path === "logical-dot" ? `${f.root}/./sessions.json` : `${f.root}/${path}.sqlite`;
    if (path === "foreign") await writeFile(storePath, "not in public inventory", { mode: 0o600 });
    const params = { ...active, sessionTarget: { ...active, storePath } };
    const manager = createProjectionEngineManager({ host: f.host, config: f.config, environment: target, binding,
      loadStore: async () => assert.fail("no archive"), loadSdk: async () => ({ ...f.sdk,
        async delegateCompactionToRuntime(p) { delegates++; assert.equal(p, params); return { ok: true, compacted: false }; } }),
    });
    try {
      if (path === "physical") assert.equal((await manager.createEngine().compact(params)).ok, true);
      else await assert.rejects(manager.createEngine().compact(params));
      assert.equal(delegates, path === "physical" ? 1 : 0);
    } finally { await manager.dispose(); await f.clean(); }
  });
for (const change of ["configured-store", "latest-session", "abort", "profile"] as const)
  test(`ALPHA-FALLBACK-001 ${change} change during final authority lookup refuses native handoff`, async () => {
    const f = await captureFixture(); let lookups = 0, delegates = 0, changed = false;
    const abort = new AbortController(), params = { ...active, sessionTarget: { ...active, storePath: f.legacyStore }, abortSignal: abort.signal };
    const host = { ...f.host,
      resolveStorePath(...args: Parameters<typeof f.host.resolveStorePath>) { return changed && change === "configured-store" ? `${f.root}/changed.json` : f.host.resolveStorePath(...args); },
      async getSessionEntryAsync(p: Parameters<typeof f.host.getSessionEntryAsync>[0]) {
        if (++lookups === 2) {
          changed = true;
          if (change === "latest-session") f.setSession("replacement");
          if (change === "abort") abort.abort();
          if (change === "profile") f.cfg.plugins.entries["observational-memory"].enabled = false;
        }
        return f.host.getSessionEntryAsync(p);
      },
    };
    const manager = createProjectionEngineManager({ host, config: f.config, environment: target, binding,
      loadStore: async () => assert.fail("no archive"), loadSdk: async () => ({ ...f.sdk,
        async delegateCompactionToRuntime() { delegates++; return { ok: true, compacted: false }; } }),
    });
    try {
      await assert.rejects(manager.createEngine().compact(params));
      assert.equal(lookups, 2, "refusal occurs at final fresh lookup, not earlier physical-path rejection");
      assert.equal(delegates, 0);
    } finally { await manager.dispose(); await f.clean(); }
  });

async function fixture(options: { recentTokens?: number; memoryText?: string; store?: (s: RuntimeStore) => RuntimeStore;
  page?: (page: any, request: ProjectionNativeRead) => unknown; view?: Pick<typeof binding, "renderCurrentMemory" | "selectMemoryOrientation">; sinkThrows?: boolean } = {}) {
  const f = await captureFixture();
  const config = { ...f.config, context: { recentTokens: options.recentTokens ?? 1 } };
  // Policy revision follows operator config, including the existing recentTokens.
  f.cfg.plugins.entries["observational-memory"].config.context = config.context;
  (f.api.pluginConfig as any).context = config.context;
  const consumer = createAcceptedCapture({ host: f.host, config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
  const params = { sessionKey: active.sessionKey, sessionId: active.sessionId, sessionTarget: { ...active }, abortSignal: new AbortController().signal };
  let turnNumber = 0, batch = 0;
  async function capture(size = 8000, generation?: string) {
    const n = turnNumber++, value = f.turn(`turn-${n}`);
    value.messages = [{ role: "user", content: `user ${n} ${"é".repeat(size)}` }, { role: "assistant", content: `answer ${n} ${"雪".repeat(size)}` }] as any;
    value.admission.entryId = `user-${n}`; value.terminal.entryId = `assistant-${n}`; value.terminal.effectiveParentId = `user-${n}`;
    if (generation) value.admission.generation = value.terminal.generation = generation;
    await consumer.commitTurn(value); return value;
  }
  await capture(); await capture(); await capture();
  const attached = await createSessionAccess(active, { host: f.host, config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
  if (attached.status !== "attached") assert.fail();
  const access = attached.binding, [scope] = await access.discoverScopes(), native = { databasePath: access.identity.databasePath, scope };
  async function observe(body: string | null = "small source-backed memory") {
    const input = ok(await store.prepareObserver({ ...native, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
    ok(await store.commitObserver({ ...native, input, batchId: `observed-${batch++}`, records: body === null ? [] : [{ id: `memory-${batch}`, text: body,
      metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null },
      derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }] }));
  }
  await observe(options.memoryText); await observe(null); await observe(null); await capture(20);
  let entries: any[] = [], captures: CapturedTurn[] = [];
  async function refresh() {
    captures = [...ok(await store.page({ ...native, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 1048576 })).targets];
    entries = captures.flatMap(c => (JSON.parse(c.messagesJson) as any[]).map((message, i) => ({ message, role: message.role,
      entryId: (i === 0 ? c.target.admission.anchor : c.target.terminal).entryId,
      parentId: (i === 0 ? c.target.admission.anchor : c.target.terminal).effectiveParentId, seq: 0 })));
    entries.forEach((e, i) => { e.seq = i + 1; });
  }
  await refresh();
  const reads: ProjectionNativeRead[] = [], costs: any[] = [], fallbacks: unknown[] = [], guidance: unknown[] = [], diagnostics: string[] = [];
  let nativeFailure: unknown;
  const sdk = { ...f.sdk, async delegateCompactionToRuntime(p: unknown) { fallbacks.push(p); return { ok: true, compacted: false, reason: "native fallback" }; } };
  const manager = createProjectionEngineManager({ host: f.host, config, environment: target, loadSdk: async () => sdk,
    loadStore: async () => options.store?.(store) ?? store, loadMemoryView: async () => options.view ?? binding,
    binding: { async compareProjectionCost(input) { costs.push(input); return binding.compareProjectionCost(input); } },
    loadProjectionSdk: async () => ({ SessionTranscriptReadFenceError: PublicFence, async readSessionTranscriptVisibleMessageDelta(r) {
      reads.push(r); if (nativeFailure) throw nativeFailure;
      const offset = r.cursor === undefined ? 0 : entries.findIndex(e => `opaque-${e.entryId}` === r.cursor) + 1;
      assert.ok(offset >= 0); if (r.cursor !== undefined && offset === 0) throw Error("unknown cursor");
      const selected = entries.slice(offset, offset + r.maxMessages), end = offset + selected.length;
      const page = { kind: "page", cursor: `opaque-${entries[end - 1].entryId}`, entries: structuredClone(selected), hasMore: end < entries.length,
        serializedBytes: selected.reduce((n, e) => n + Buffer.byteLength(JSON.stringify(e)) + 1, 0) };
      return options.page ? options.page(page, r) : page;
    } }),
    loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition(context) { guidance.push(context); return "native workspace guidance"; } }),
    diagnostic(code) { diagnostics.push(code); if (options.sinkThrows) throw Error("secret sink"); },
  });
  const engine = manager.createEngine();
  const assembly = () => ({ sessionId: active.sessionId, sessionKey: active.sessionKey, availableTools: new Set(["om_recall"]), citationsMode: "on",
    messages: [{ role: "user", content: "unmatched leading" }, ...entries.flatMap((e, i) => [e.message, ...(i === 1 ? [{ role: "assistant", content: "unmatched interleaved" }] : [])]), { role: "user", content: "current exchange" }] });
  async function duplicateScope() {
    const acquired = await store.acquire({ databasePath: native.databasePath, locator: access.locator, nativeGeneration: "another-captured-generation" });
    assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const other = { databasePath: native.databasePath, scope: acquired.scope };
    for (const c of captures.slice(0, 3)) {
      const target = structuredClone(c.target);
      target.admission.anchor.nativeGeneration = target.terminal.nativeGeneration = "another-captured-generation";
      ok(await store.capture({ ...other, target, captureFormat: c.captureFormat, messagesJson: c.messagesJson }));
    }
    for (let i = 0; i < 3; i++) {
      const input = ok(await store.prepareObserver({ ...other, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
      ok(await store.commitObserver({ ...other, input, batchId: `other-generation-${i}`, records: [] }));
    }
    return other;
  }
  return { ...f, config, scope, native, captures, access, engine, manager, params, capture, observe, refresh, reads, costs, fallbacks, guidance, diagnostics, duplicateScope,
    assembly, entries: () => entries, failNative(error: unknown) { nativeFailure = error; },
    async clean() { await manager.dispose(); await access.dispose(); await consumer.dispose(); await f.clean(); } };
}

test("opt-in common compaction delegates rather than replacing raw with a legacy source graph", async () => {
  const f = await fixture();
  let manager: ReturnType<typeof createProjectionEngineManager> | undefined;
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const saved = ok(await store.readSelectedProjection(f.native));
    const config = { ...f.config, backfill: { ...f.config.backfill, enabled: true } };
    f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: true };
    const delegated: unknown[] = [], result = { ok: true, compacted: false, reason: "native fallback" };
    let stateReads = 0, bodyReads = 0, saves = 0, comparisons = 0, viewLoads = 0, sourceLoads = 0;
    manager = createProjectionEngineManager({ host: f.host, config, environment: target,
      loadSdk: async () => ({ ...f.sdk, async delegateCompactionToRuntime(p) { delegated.push(p); return result; } }),
      loadStore: async () => ({ ...store,
        async readProjectionState(r) { stateReads++; return store.readProjectionState(r); },
        async readRecordBound(r) { bodyReads++; return store.readRecordBound(r); },
        async saveProjection(r) { saves++; return store.saveProjection(r); },
      }),
      loadMemoryView: async () => { viewLoads++; return binding; },
      loadOwnerMemoryRendering: async () => binding,
      loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition: () => "native guidance" }),
      loadProjectionSdk: async () => { sourceLoads++; throw Error("legacy source correspondence is not common-memory coverage"); },
      binding: { async compareProjectionCost(r) { comparisons++; return binding.compareProjectionCost(r); } },
    });
    const engine = manager.createEngine();
    assert.equal(await engine.compact(f.params), result);
    assert.deepEqual(delegated, [f.params]); assert.equal(delegated[0], f.params, "native receives the original callback object");
    const params = { ...f.assembly(), tokenBudget: 100000 };
    assert.equal((await engine.assemble(params)).messages, params.messages, "legacy S1 never authorizes removal in common mode");
    assert.deepEqual({ stateReads, bodyReads, saves, comparisons, viewLoads, sourceLoads },
      { stateReads: 0, bodyReads: 0, saves: 0, comparisons: 0, viewLoads: 0, sourceLoads: 0 });
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)), saved);
  } finally { await manager?.dispose(); await f.clean(); }
});

test("ALPHA-CONTEXT-001 first-addition-only consumer retains exact S1 through later success and refusal", async () => {
  let refuseRead = false;
  const f = await fixture({ store: s => ({ ...s, async readSelectedProjection(r) {
    if (refuseRead) return { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" };
    return s.readSelectedProjection(r);
  } }) });
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const carrier = f.costs[0].next.carrierText;
    const raw = f.assembly(), original = structuredClone(raw.messages);
    refuseRead = true;
    const initial = await f.engine.assemble(raw);
    assert.equal(initial.messages, raw.messages);
    // Native lifecycle applies this addition once. Loop callbacks apply messages only.
    const system = initial.systemPromptAddition;
    refuseRead = false;
    const later = await f.engine.assemble(raw);
    assert.equal(system, "native workspace guidance");
    const inserted = later.messages[1];
    assert.deepEqual(inserted.content, [{ type: "text", text: carrier }]);
    assert.equal(inserted.role, "user"); assert.equal(typeof inserted.timestamp, "number");
    assert.deepEqual(Object.keys(inserted).sort(), ["content", "role", "timestamp"]);
    assert.equal(JSON.stringify(later.messages), JSON.stringify([original[0], inserted, original[3], ...original.slice(8)]));
    assert.deepEqual(raw.messages, original, "input is never mutated");
    assert.equal(later.systemPromptAddition, system);
    assert.equal(later.estimatedTokens, projectionAssemblyEstimate(later.messages, system));
    assert.ok(!system.includes(carrier));
    // Success then refusal preserves whichever snapshot the host supplies.
    refuseRead = true;
    assert.equal((await f.engine.assemble(raw)).messages, raw.messages);
    const projected = { ...raw, messages: later.messages };
    assert.equal((await f.engine.assemble(projected)).messages, projected.messages);
    refuseRead = false;
    assert.equal((await f.engine.assemble(projected)).messages, projected.messages, "no originals, no new mapping authority");
    const again = await f.engine.assemble(raw);
    assert.equal(again.messages.filter((m: any) => JSON.stringify(m.content).includes("<om-context-v2>")).length, 1);
    assert.deepEqual(again.messages[1].content, inserted.content);
    const forged = { ...raw, messages: [{ role: "user", content: projectionCarrier("not source evidence") }, ...original.slice(8)] };
    assert.equal((await f.engine.assemble(forged)).messages, forged.messages, "carrier-looking text is not source authority");
  } finally { await f.clean(); }
});

test("real compact saves cheaper S1; independent assemble retains unmatched/current raw and only saved S1 after P2", async () => {
  const f = await fixture();
  try {
    const before = ok(await store.readProjectionState(f.native));
    assert.deepEqual(await f.engine.compact(f.params), { ok: true, compacted: true });
    const saved = ok(await store.readSelectedProjection(f.native)).selected!;
    assert.equal(saved.manifest.source.selectedTurnCount, 3); assert.equal(f.costs.length, 1);
    assert.equal(f.fallbacks.length, 0); assert.deepEqual(ok(await store.readProjectionState(f.native)), before);
    await f.observe("newer P2 must not silently replace S1");
    const assembly = f.assembly(), original = structuredClone(assembly.messages);
    const result = await f.engine.assemble(assembly);
    assert.equal(JSON.stringify(result.messages), JSON.stringify([original[0], result.messages[1], original[3], ...original.slice(8)]));
    assert.deepEqual(result.messages[1].content, [{ type: "text", text: f.costs[0].next.carrierText }]);
    assert.equal(result.messages[1].role, "user");
    assert.equal(result.systemPromptAddition, "native workspace guidance");
    assert.ok(!JSON.stringify(result.messages).includes("newer P2"));
    assert.deepEqual(f.guidance[0], { availableTools: assembly.availableTools, citationsMode: assembly.citationsMode, agentSessionKey: assembly.sessionKey });
    assert.equal((f.guidance[0] as any).availableTools, assembly.availableTools);
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)).selected, saved);
    assert.ok(result.estimatedTokens > 0); assert.equal(result.projectionMode, undefined);
  } finally { await f.clean(); }
});
test("reusable S1 plus only newly covered originals blocks an all-raw false positive and never retries save", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const selected = ok(await store.readSelectedProjection(f.native));
    await f.observe("large newer memory ".repeat(400));
    assert.equal((await f.engine.compact(f.params)).compacted, false);
    assert.equal(f.fallbacks[0], f.params); assert.equal((f.fallbacks[0] as any).abortSignal, f.params.abortSignal);
    assert.equal(f.costs[1].baseline.kind, "reusable");
    assert.ok(f.costs[1].baseline.selection.carrierText.length < f.costs[1].next.carrierText.length);
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)), selected);
    const compared = await binding.compareProjectionCost({ ...f.costs[1], baseline: { kind: "raw", reason: "absent" } });
    assert.equal(compared.status, "projection_compared"); if (compared.status === "projection_compared") assert.equal(compared.result.decision, "reduced");
  } finally { await f.clean(); }
});
test("same-prefix genuinely cheaper canonical successor may replace reusable S1", async () => {
  const f = await fixture({ memoryText: "long retained memory ".repeat(300) });
  try {
    // Existing maintenance requires at least two fully read consolidation parents.
    await f.observe("second source-backed parent");
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const s1 = ok(await store.readSelectedProjection(f.native)).selected!;
    const reflect = ok(await store.prepareReflector({ ...f.native, processingStart: "0", limit: 64, maxBytes: 2097152 })); assert.ok(reflect);
    ok(await store.commitReflector({ ...f.native, input: reflect, batchId: "examined-for-maintenance", records: [] }));
    const snapshot = ok(await store.readActiveMemorySnapshot({ ...f.native, processingStart: "0" }));
    const attempt = ok(await store.beginMaintenance({ ...f.native, snapshot, kind: "observation", attemptId: "cheaper-carrier", identity: {
      pressure: "100", target: "50", renderer: "fixture", estimator: "fixture", policy: "fixture", operatorRetry: null,
    } }));
    const fullyRead = ok(await store.readMemberships({ ...f.native, processingStart: "0", cut: snapshot.cut, headers: snapshot.active.map(r => r.header) }));
    const original = ok(await store.readRecordBound({ ...f.native, header: snapshot.active[0].header, upperRevision: snapshot.cut, maxBytes: 2097152 })); assert.ok(original);
    ok(await store.publishMaintenance({ ...f.native, proposal: { snapshot, attempt, batchId: "smaller-same-prefix", fullyRead,
      additions: [{ ...original.record, id: "smaller-memory", text: "shorter retained representative", derivation: { kind: "consolidated_observation", observationIds: snapshot.active.map(r => r.header.id) } }],
      changes: snapshot.active.map(r => ({ recordId: r.header.id, action: { action: "remove" as const, reason: "superseded" as const, rationale: "retained representative", replacements: ["smaller-memory"] } })),
    } }));
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const s2 = ok(await store.readSelectedProjection(f.native)).selected!;
    assert.notEqual(s2.head.selectionId, s1.head.selectionId);
    assert.equal(s2.manifest.source.selectedTurnCount, s1.manifest.source.selectedTurnCount);
    assert.equal(f.costs[1].baseline.kind, "reusable");
    assert.ok(f.costs[1].next.carrierText.length < f.costs[1].baseline.selection.carrierText.length);
  } finally { await f.clean(); }
});

test("recentTokens keeps whole examined turns, mandatory suffix and real prefix cursor; reusable S1 never shrinks", async () => {
  const f = await fixture({ recentTokens: 11000 });
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const s1 = ok(await store.readSelectedProjection(f.native)).selected!;
    assert.equal(s1.manifest.source.selectedTurnCount, 2);
    assert.equal(s1.manifest.source.turns.length, 3);
    assert.equal(s1.manifest.source.selectedTerminalCursor, "opaque-assistant-1");
    assert.ok(f.reads.some(r => r.maxMessages === 4));
    const assembled = await f.engine.assemble(f.assembly());
    assert.equal(JSON.stringify(assembled.messages.slice(-5)), JSON.stringify([...f.entries().slice(4).map(e => e.message), { role: "user", content: "current exchange" }]));
    // Same memory and prefix is not progress. The reusable prefix is still the minimum.
    assert.equal((await f.engine.compact(f.params)).compacted, false);
    assert.equal(f.costs[1].next.source.selectedTurnCount, 2);
  } finally { await f.clean(); }
});
test("complete catalog scanning refuses ambiguous candidates and uncertainty, never discovery-order recency", async () => {
  let uncertain = false, reads = 0;
  const f = await fixture({ store: s => ({ ...s, async readSelectedProjection(r) {
    if (uncertain && ++reads === 2) throw Error("second-scope read unavailable");
    return s.readSelectedProjection(r);
  } }) });
  try {
    await f.duplicateScope();
    assert.equal((await f.engine.compact(f.params)).compacted, false);
    assert.equal(f.costs.length, 0); assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
    uncertain = true;
    assert.equal((await f.engine.compact(f.params)).compacted, false);
    assert.equal(reads, 2); assert.equal(f.costs.length, 0);
  } finally { await f.clean(); }
});
test("assembly evaluates all saved scopes and refuses two compatible mapped selections", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const s1 = ok(await store.readSelectedProjection(f.native)).selected!, other = await f.duplicateScope();
    const state = ok(await store.readProjectionState(other));
    ok(await store.saveProjection({ ...other, request: { selectionId: "another-saved-selection", expectedPredecessor: null,
      state, bodies: [], source: s1.manifest.source, policyBinding: s1.manifest.policyBinding } }));
    const params = f.assembly(), result = await f.engine.assemble(params);
    assert.equal(result.messages, params.messages); assert.equal(result.systemPromptAddition, "native workspace guidance");
  } finally { await f.clean(); }
});

test("reusable S1 cannot be bypassed through another scope's raw baseline", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const selected = ok(await store.readSelectedProjection(f.native));
    const other = await f.duplicateScope();
    // P2 A now covers an accepted entry absent from the native view. S1 A remains valid.
    await f.capture(2); await f.observe(null); await f.observe();
    assert.equal((await f.engine.compact(f.params)).compacted, false);
    assert.equal(f.costs.length, 1, "cross-scope replacement must refuse before comparison/save");
    assert.deepEqual(ok(await store.readSelectedProjection(f.native)), selected);
    assert.equal(ok(await store.readSelectedProjection(other)).selected, null);
  } finally { await f.clean(); }
});

test("large recent target makes no new selection and keeps mandatory raw unchanged", async () => {
  const f = await fixture({ recentTokens: 1000000 });
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, false); assert.equal(f.costs.length, 0);
    assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
    const params = f.assembly(), result = await f.engine.assemble(params);
    assert.equal(result.messages, params.messages); assert.equal(result.systemPromptAddition, "native workspace guidance");
  } finally { await f.clean(); }
});
for (const outcome of ["unknown", "withheld"] as const) test(`${outcome} save cannot report compaction and fallback preserves original parameters`, async () => {
  let saves = 0;
  const f = await fixture({ store: s => ({ ...s, async saveProjection(r) {
    saves++; const saved = await s.saveProjection(r); if (outcome === "unknown") throw Error("lost receipt");
    f.setSession("replacement"); return saved;
  }, async readSavedProjection() { throw Error("readback unavailable"); } }) });
  try {
    const result = f.engine.compact(f.params);
    if (outcome === "withheld") await assert.rejects(result); else assert.equal((await result).compacted, false);
    assert.equal(saves, 1); assert.ok(ok(await store.readSelectedProjection(f.native)).selected);
    assert.equal(f.fallbacks.length, outcome === "unknown" ? 1 : 0);
    if (outcome === "unknown") assert.ok(f.diagnostics.includes("OM_PROJECTION_SAVE_UNKNOWN"));
  } finally { await f.clean(); }
});
test("cancel/dispose joins an issued source read, cannot fall back or emit stale projection; capture lifetime stays separate", async () => {
  const issued = gate(), release = gate(); let hold = false;
  const f = await fixture({ store: s => ({ ...s, async page(r) { const result = await s.page(r); if (hold) { issued.release(); await release.promise; } return result; } }) });
  try {
    hold = true;
    const pending = f.engine.compact(f.params), rejected = assert.rejects(pending);
    await issued.promise;
    let joined = false; const closing = f.engine.dispose().then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false);
    release.release(); await rejected; await closing;
    assert.equal(f.fallbacks.length, 0); assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
    await f.capture(2); // Per-engine disposal never owns capture.
  } finally { release.release(); await f.clean(); }
});
for (const kind of ["abort", "key-cleanup"] as const) test(`${kind} closes callback admission without turning cancellation into native fallback or a permanent key tombstone`, async () => {
  const issued = gate(), release = gate(); let hold = true;
  const f = await fixture({ store: s => ({ ...s, async page(r) { const result = await s.page(r); if (hold) { issued.release(); await release.promise; } return result; } }) });
  try {
    const controller = new AbortController(), params = { ...f.params, abortSignal: controller.signal };
    const pending = f.engine.compact(params), rejected = assert.rejects(pending);
    await issued.promise;
    const closing = kind === "key-cleanup" ? f.manager.invalidateKey(active.sessionKey) : undefined;
    if (kind === "abort") controller.abort();
    release.release(); await rejected; await closing;
    assert.equal(f.fallbacks.length, 0); assert.equal(ok(await store.readSelectedProjection(f.native)).selected, null);
    hold = false;
    assert.equal((await f.engine.compact(f.params)).compacted, true);
  } finally { release.release(); await f.clean(); }
});

test("true public fence survives; lookalikes preserve raw, worker bypass performs no source or guidance work", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    const fence = new PublicFence("native host handles this"), params = f.assembly(); f.failNative(fence);
    await assert.rejects(f.engine.assemble(params), e => e === fence);
    assert.deepEqual(f.diagnostics, [], "genuine fence is never logged as ordinary refusal");
    f.failNative(Object.assign(new Error("lookalike"), { name: "SessionTranscriptReadFenceError" }));
    assert.equal((await f.engine.assemble(params)).messages, params.messages);
    const before = [f.reads.length, f.guidance.length, f.lookups.length];
    const worker = { sessionId: "worker", sessionKey: "agent:om-worker:dedicated", messages: [{ role: "user", content: "helper" }] };
    assert.equal((await f.engine.assemble(worker)).messages, worker.messages);
    assert.deepEqual([f.reads.length, f.guidance.length, f.lookups.length], before);
  } finally { await f.clean(); }
});
test("assembly refuses ambiguous mapping, orphaned retained tools and unsupported copy input without dropping raw elements", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    for (const kind of ["duplicate", "orphan", "copy", "messages", "bytes", "nodes", "depth"] as const) {
      const params = f.assembly();
      if (kind === "duplicate") params.messages.push(structuredClone(f.entries()[0].message));
      if (kind === "orphan") params.messages.push({ role: "toolResult", toolName: "read", toolCallId: "missing", content: "unmatched tool" } as any);
      if (kind === "copy") params.messages.push({ role: "user", get content() { return assert.fail("copy must not invoke getter"); } } as any);
      if (kind === "messages") while (params.messages.length < 129) params.messages.push({ role: "user", content: "retained" });
      if (kind === "bytes") params.messages.push({ role: "user", content: '"'.repeat(600_000) });
      if (kind === "nodes") params.messages.push({ role: "user", content: Array.from({ length: 50_000 }, () => null) } as any);
      if (kind === "depth") { const deep: any = {}; let end = deep; for (let i = 0; i < 65; i++) end = end.next = {}; params.messages.push({ role: "user", content: deep } as any); }
      f.diagnostics.length = 0;
      const result = await f.engine.assemble(params);
      assert.equal(result.messages, params.messages); assert.equal(result.systemPromptAddition, "native workspace guidance");
      if (kind === "duplicate" || kind === "orphan") assert.ok(f.diagnostics.includes(`OM_PROJECTION_REFUSAL_${kind === "duplicate" ? "MAPPING" : "CONTINUATION"}_UNAVAILABLE`));
    }
  } finally { await f.clean(); }
});

for (const mode of ["selected", "body", "render", "rebuilding", "tail", "invalid-suffix", "suffix"] as const)
  test(`first projection diagnostic survives nested catches: ${mode}`, async () => {
    let failing = false;
    const f = await fixture({ sinkThrows: true,
      view: { ...binding, async renderCurrentMemory(r) { if (failing && mode === "render") throw Error("SECRET render body"); return binding.renderCurrentMemory(r); } },
      store: s => ({ ...s,
        async readSelectedProjection(r) { if (failing && mode === "selected") return { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" }; return s.readSelectedProjection(r); },
        async readRecordBound(r) { if (failing && mode === "body") return { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" }; return s.readRecordBound(r); },
      }),
      page(page, request) {
        if (!failing) return page;
        if (mode === "rebuilding") return { kind: "unavailable", reason: "projection_rebuilding", SECRET: "protected source" };
        if (mode === "tail" && page.entries.length === 0) return { ...page, cursor: "SECRET bad tail" };
        if ((mode === "suffix" || mode === "invalid-suffix") && request.cursor === "opaque-assistant-2") return { ...page, entries: [],
          ...(mode === "suffix" ? { serializedBytes: 0 } : {}) };
        return page;
      },
    });
    try {
      assert.equal((await f.engine.compact(f.params)).compacted, true); failing = true;
      const params = f.assembly(), result = await f.engine.assemble(params);
      assert.equal(result.messages, params.messages);
      const expected = { selected: "SELECTED_READ_STORAGE_FAILURE", body: "SAVED_BODY_READ_BINDING_MISMATCH", render: "RENDER_UNAVAILABLE",
        rebuilding: "NATIVE_FULL_PROJECTION_REBUILDING", tail: "EMPTY_TAIL_MISMATCH", "invalid-suffix": "NATIVE_SUFFIX_INVALID", suffix: "SAVED_SUFFIX_MISMATCH" }[mode];
      assert.deepEqual(f.diagnostics, ["OM_PROJECTION_WITHHELD", `OM_PROJECTION_REFUSAL_${expected}`]);
      assert.ok(!JSON.stringify(f.diagnostics).includes("SECRET"));
    } finally { await f.clean(); }
  });

test("concurrent projection callbacks keep independent first-failure evidence", async () => {
  let failing = false, calls = 0;
  const entered = gate(), release = gate();
  const f = await fixture({ store: s => ({ ...s, async readSelectedProjection(r) {
    if (failing && ++calls === 1) { entered.release(); await release.promise; return { wireVersion: 3, status: "error", code: "STORAGE_FAILURE" }; }
    return s.readSelectedProjection(r);
  } }) });
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true); failing = true;
    const one = f.assembly(), pending = f.engine.assemble(one); await entered.promise;
    const two = await f.engine.assemble(f.assembly());
    assert.equal(two.messages[1].content[0].text, f.costs[0].next.carrierText);
    assert.equal(two.systemPromptAddition, "native workspace guidance");
    assert.deepEqual(f.diagnostics, []); release.release(); assert.equal((await pending).messages, one.messages);
    assert.deepEqual(f.diagnostics, ["OM_PROJECTION_WITHHELD", "OM_PROJECTION_REFUSAL_SELECTED_READ_STORAGE_FAILURE"]);
  } finally { release.release(); await f.clean(); }
});

test("reset and rewrite independently withhold saved S1; exact deletion revokes before new reads and allows replacement", async () => {
  const f = await fixture();
  try {
    assert.equal((await f.engine.compact(f.params)).compacted, true);
    f.entries()[0].message.content = "rewritten source";
    let params = f.assembly(); assert.equal((await f.engine.assemble(params)).messages, params.messages);
    assert.deepEqual(f.diagnostics, [], "ordinary source mismatch is not a refusal diagnostic");
    await f.refresh(); assert.equal((await store.resetLocator({ databasePath: f.native.databasePath, locator: f.access.locator })).status, "ok");
    params = f.assembly(); assert.equal((await f.engine.assemble(params)).messages, params.messages);
    await f.manager.invalidate(active); const before = f.lookups.length;
    await assert.rejects(f.engine.assemble(params)); assert.equal(f.lookups.length, before);
    f.setSession("replacement"); const other = { ...params, sessionId: "replacement" };
    assert.equal((await f.engine.assemble(other)).messages, other.messages);
  } finally { await f.clean(); }
});
