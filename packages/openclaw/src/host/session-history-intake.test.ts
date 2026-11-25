import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import type { RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { actualStore, addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccess, SessionAccessOptions } from "./session-access.ts";
import type { HistoryIntakeSdk } from "./history-intake.ts";
import { parseOmConfig } from "../config.ts";

function ok<T>(reply: RuntimeResult<T>): T { assert.equal(reply.status, "ok", JSON.stringify(reply)); if (reply.status !== "ok") assert.fail(); return reply.result; }
async function fixture(enabled = true, count = 20) {
  const f = await captureFixture({ enabled, lookbackDays: 0.25 }), store = actualStore();
  const baseTurn = f.turn(), turn = { ...baseTurn, admission: { ...baseTurn.admission, effectiveParentId: `old-${count - 1}`, rawSeq: count, activeMessagePosition: count } };
  turn.terminal.rawSeq = count + 1; turn.terminal.activeMessagePosition = count + 1;
  const events = [...Array.from({ length: count }, (_, i) => ({ type: "message", id: `old-${i}`, parentId: i ? `old-${i - 1}` : null,
    timestamp: i, message: { role: "user", content: `invented old ${i}` } })),
  { type: "message", id: "user-entry", parentId: `old-${count - 1}`, timestamp: count + 10, message: turn.messages[0] },
  { type: "message", id: "terminal", parentId: "user-entry", timestamp: count + 11, message: turn.messages[1] }];
  const consumer = f.consumer(store); assert.deepEqual(await consumer.commitTurn(turn), { status: "committed" }); await consumer.dispose();
  const state = { loads: 0, reads: 0 };
  const sdk: HistoryIntakeSdk = { async loadTranscriptEvents(request) {
    assert.equal(this, sdk); assert.deepEqual(request, { agentId: "main", sessionKey: "agent:main:main", sessionId: "old", storePath: f.legacyStore });
    state.reads++; return events;
  } };
  async function attach(runtime = store, overrides: Partial<SessionAccessOptions> = {}) {
    const result = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => runtime,
      loadHistoryIntakeModule: async specifier => { assert.equal(specifier, "openclaw/plugin-sdk/session-store-runtime"); state.loads++; return sdk; },
      loadHistoricalObserverPreparation: async () => loadNativeBinding(addonPath), ...overrides,
    });
    if (result.status !== "attached") assert.fail();
    const access = result.binding, scopes = await access.discoverScopes();
    return { access, scope: scopes[0] };
  }
  return { f, store, state, sdk, events, attach };
}

test("installed access prepares the stored cutoff/current soft target, resumes a confirmed whole checkpoint without native reload, and ends read-only", async () => {
  const x = await fixture(true, 4); let access: SessionAccess | undefined;
  try {
    const initial = await x.attach(); access = initial.access;
    assert.deepEqual(await access.prepareHistoricalObserver!(initial.scope), { kind: "no_binding" });
    assert.throws(() => access!.prepareHistoricalObserver!({ ...initial.scope, sessionId: "foreign" }));
    assert.throws(() => access!.prepareHistoricalObserver!({ ...initial.scope, nativeGeneration: "unissued" }));
    const owned = { databasePath: access.identity.databasePath, scope: initial.scope,
      expected: ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: initial.scope })) };
    const boundary = ok(await x.store.readBackfillBoundary(owned)); assert.ok(boundary); assert.ok(boundary.setup.lookbackCutoffMs);
    x.events[0].timestamp = Number(boundary.setup.lookbackCutoffMs) - 1;
    Object.assign(x.events[1], { type: "compaction", summary: "invented generated", firstKeptEntryId: "old-0", tokensBefore: 12 });
    delete (x.events[1] as { message?: unknown }).message;
    // Unknown time is retained. The immutable setup cutoff must not be recomputed.
    for (const event of x.events.slice(2, 4)) delete (event as { timestamp?: number }).timestamp;
    const sealed = await access.intakeHistory!(initial.scope); assert.equal(sealed.status, "sealed"); if (sealed.status !== "sealed") assert.fail();
    await access.dispose();
    Object.assign(x.f.cfg.plugins.entries["observational-memory"].config, { observer: { batchMaxTokens: 1 }, backfill: { enabled: true, lookbackDays: 1 } });
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    let hydrated = 0;
    const runtime: RuntimeStore = { ...x.store, async readHistoricalEntriesBound(r) {
      hydrated += r.headers.length; assert.equal(r.headers.length, 4); return x.store.readHistoricalEntriesBound(r);
    }, read: async () => assert.fail("accepted bodies are not preparation metadata"), acquire: async () => assert.fail("no acquisition"),
    prepareHistoricalObserver: async () => assert.fail("no broad body preparation"), readSealedHistoricalEntries: async () => assert.fail("metadata first") };
    const reopened = await x.attach(runtime, { config: parsed.config, loadHistoryIntakeModule: async () => assert.fail("no native transcript reload") }); access = reopened.access;
    const before = await readFile(access.identity.databasePath), unit = await access.prepareHistoricalObserver!(reopened.scope);
    assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
    assert.equal(unit.input.startOrdinal, "0"); assert.equal(unit.input.endOrdinal, "3"); assert.equal(unit.input.entries.length, 3);
    assert.deepEqual(unit.dispositions, [{ ordinal: "0", disposition: { kind: "excluded", reason: "before_lookback" } },
      { ordinal: "1", disposition: { kind: "excluded", reason: "generated_summary" } }, { ordinal: "2", disposition: { kind: "examined" } }]);
    assert.equal(unit.sources.length, 1); assert.deepEqual(unit.sources[0].source, unit.input.entries[2].source);
    assert.equal(unit.sources[0].fields.capturedJson, unit.input.entries[2].rawJson); assert.equal(unit.sources[0].scope.nativeGeneration, undefined);
    assert.equal(hydrated, 4, "authorize/hydrate the actual page, return only the selected unit");
    assert.deepEqual(await readFile(access.identity.databasePath), before);
    // Synthetic clean-empty checkpoint, not a model or publication grant.
    const historicalOwned = { databasePath: access.identity.databasePath, scope: sealed.metadata.descriptor.scope, expected: owned.expected };
    ok(await x.store.commitInstalledHistoricalObserver({ ...historicalOwned, batchId: "synthetic-whole", input: unit.input, dispositions: unit.dispositions, records: [] }));
    await access.dispose();
    const next = await x.attach(x.store, { config: parsed.config }); access = next.access;
    const checkpoint = await readFile(access.identity.databasePath), tail = await access.prepareHistoricalObserver!(next.scope);
    assert.equal(tail.kind, "whole"); if (tail.kind !== "whole") assert.fail();
    assert.equal(tail.input.startOrdinal, "3"); assert.equal(tail.input.expectedStageRevision, "1"); assert.equal(tail.input.endOrdinal, "4");
    assert.deepEqual(await readFile(access.identity.databasePath), checkpoint);
    ok(await x.store.commitInstalledHistoricalObserver({ ...historicalOwned, batchId: "synthetic-tail", input: tail.input, dispositions: tail.dispositions, records: [] }));
    const end = await readFile(access.identity.databasePath);
    assert.deepEqual(await access.prepareHistoricalObserver!(next.scope), { kind: "end" });
    assert.deepEqual(await readFile(access.identity.databasePath), end); assert.equal(x.state.reads, 1);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("installed access resumes an actual synthetic fragment checkpoint using one header and the saved plan", async () => {
  const x = await fixture(true, 1); let access: SessionAccess | undefined;
  try {
    delete (x.events[0] as { timestamp?: number }).timestamp; x.events[0].message.content = "雪".repeat(50000);
    const first = await x.attach(); access = first.access;
    await access.intakeHistory!(first.scope);
    const unit = await access.prepareHistoricalObserver!(first.scope); assert.equal(unit.kind, "fragment"); if (unit.kind !== "fragment") assert.fail();
    const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: first.scope }));
    ok(await x.store.commitInstalledHistoricalObserverFragment({ databasePath: access.identity.databasePath, scope: unit.input.descriptor.scope,
      expected, batchId: "synthetic-fragment", input: unit.input, records: [] }));
    await access.dispose();
    let headers = 0, plans = 0;
    const runtime: RuntimeStore = { ...x.store, async readHistoricalSourceHeaders(r) { headers++; assert.equal(r.limit, 1); assert.equal(r.startOrdinal, "0"); return x.store.readHistoricalSourceHeaders(r); },
      async readHistoricalFragmentPlan(r) { plans++; assert.equal(r.ordinal, "0"); return x.store.readHistoricalFragmentPlan(r); } };
    const next = await x.attach(runtime); access = next.access;
    const before = await readFile(access.identity.databasePath), resumed = await access.prepareHistoricalObserver!(next.scope);
    assert.equal(resumed.kind, "fragment"); if (resumed.kind !== "fragment") assert.fail();
    assert.equal(resumed.input.fragmentIndex, "1"); assert.equal(resumed.input.expectedStageRevision, "1");
    assert.deepEqual(resumed.input.plan, unit.input.plan); assert.deepEqual(resumed.input.entry, unit.input.entry);
    assert.equal(headers, 1); assert.equal(plans, 1); assert.equal(x.state.reads, 1);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("installed metadata-to-body replacement fences identity, owner/window, progress and configuration before hydration", async () => {
  for (const reason of ["identity", "window", "progress", "config", "descriptor", "header"] as const) {
    const x = await fixture(true, 1); let access: SessionAccess | undefined;
    try {
      delete (x.events[0] as { timestamp?: number }).timestamp;
      const first = await x.attach(); access = first.access; await access.intakeHistory!(first.scope);
      const unit = await access.prepareHistoricalObserver!(first.scope); assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
      const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: first.scope }));
      await access.dispose(); let bodies = 0;
      const runtime: RuntimeStore = { ...x.store, async readHistoricalSourceHeaders(r) {
        const reply = await x.store.readHistoricalSourceHeaders(r);
        if (reason === "identity") x.f.setSession("replacement");
        if (reason === "window") assert.equal((await x.store.resetLocator({ databasePath: r.databasePath, locator: access!.locator })).status, "ok");
        if (reason === "progress") ok(await x.store.commitInstalledHistoricalObserver({ databasePath: r.databasePath, scope: r.scope, expected,
          batchId: "concurrent-synthetic", input: unit.input, dispositions: unit.dispositions, records: [] }));
        if (reason === "config") x.f.cfg.plugins.entries["observational-memory"].config.observer = { batchMaxTokens: 1 };
        if (reason === "descriptor" && reply.status === "ok") return { ...reply, result: { ...reply.result, descriptor: { ...r.descriptor, importId: "foreign" } } };
        if (reason === "header" && reply.status === "ok") return { ...reply, result: { ...reply.result, headers: reply.result.headers.map(h => ({ ...h, native: { ...h.native, entryId: "replaced" } })) } };
        return reply;
      }, async readHistoricalEntriesBound(r) { bodies++; assert.equal(reason, "header", "replacement must fence before issuing body read"); return x.store.readHistoricalEntriesBound(r); } };
      const next = await x.attach(runtime); access = next.access;
      await assert.rejects(access.prepareHistoricalObserver!(next.scope), /^Error: OM_/);
      assert.equal(bodies, reason === "header" ? 1 : 0);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("installed preparation joins issued reads on closure and withholds results after final pure preparation checks", async () => {
  for (const phase of ["headers", "body", "pure", "pure_config", "pure_identity"] as const) {
    const x = await fixture(true, 1), entered = gate(), release = gate(); let access: SessionAccess | undefined;
    try {
      delete (x.events[0] as { timestamp?: number }).timestamp;
      const first = await x.attach(); access = first.access; await access.intakeHistory!(first.scope); await access.dispose();
      const runtime: RuntimeStore = { ...x.store, async readHistoricalSourceHeaders(r) { const result = await x.store.readHistoricalSourceHeaders(r);
        if (phase === "headers") { entered.release(); await release.promise; } return result; },
      async readHistoricalEntriesBound(r) { const result = await x.store.readHistoricalEntriesBound(r);
        if (phase === "body") { entered.release(); await release.promise; } return result; } };
      const native = loadNativeBinding(addonPath);
      const next = await x.attach(runtime, { loadHistoricalObserverPreparation: async () => ({ ...native, async prepareSourceFields(r) {
        const result = await native.prepareSourceFields(r); if (phase === "pure" || phase === "pure_config" || phase === "pure_identity") { entered.release(); await release.promise; } return result;
      } }) }); access = next.access;
      const before = await readFile(access.identity.databasePath), pending = access.prepareHistoricalObserver!(next.scope), rejected = assert.rejects(pending);
      await entered.promise; let settled = false;
      if (phase === "pure_config") x.f.cfg.plugins.entries["observational-memory"].config.observer = { batchMaxTokens: 1 };
      if (phase === "pure_identity") x.f.setSession("replacement");
      const disposed = phase === "pure_config" || phase === "pure_identity" ? undefined : access.dispose().then(() => { settled = true; });
      await Promise.resolve(); assert.equal(settled, false);
      release.release(); await rejected; await disposed; assert.equal(settled, disposed !== undefined);
      assert.deepEqual(await readFile(access.identity.databasePath), before); assert.equal(x.state.reads, 1);
    } finally { release.release(); await access?.dispose(); await x.f.clean(); }
  }
});

test("intake operation fan-out is bounded for one versus two append chunks", async t => {
  const measurements: { host: number; calls: Record<string, number> }[] = [];
  for (const count of [16, 32]) {
    const x = await fixture(true, count); let access: SessionAccess | undefined;
    try {
      const calls: Record<string, number> = {};
      const runtime = Object.fromEntries(Object.entries(x.store).map(([name, method]) => [name, typeof method !== "function" ? method : (...args: unknown[]) => {
        calls[name] = (calls[name] ?? 0) + 1; return method.apply(x.store, args);
      }])) as unknown as RuntimeStore;
      const bound = await x.attach(runtime); access = bound.access;
      x.f.lookups.length = 0; for (const name of Object.keys(calls)) delete calls[name];
      const result = await access.intakeHistory!(bound.scope);
      assert.equal(result.status, "sealed"); if (result.status !== "sealed") assert.fail();
      assert.equal(result.metadata.storedEventCount, String(count));
      assert.equal(x.state.reads, 1); assert.equal(calls.appendHistoricalEntries, count / 16);
      measurements.push({ host: x.f.lookups.length, calls });
    } finally { await access?.dispose(); await x.f.clean(); }
  }
  t.diagnostic(JSON.stringify(measurements));
  // Fresh pre/post proofs per protected operation, not a recursive proof per
  // policy-context callback or per metadata column. Leave room for proof changes.
  for (const m of measurements) {
    assert.ok(m.host <= 300, `host lookups: ${m.host}`);
    assert.ok(Object.values(m.calls).reduce((a, b) => a + b, 0) <= 180, JSON.stringify(m.calls));
  }
  assert.ok(measurements[1].host - measurements[0].host <= 30);
  const total = (m: typeof measurements[number]) => Object.values(m.calls).reduce((a, b) => a + b, 0);
  assert.ok(total(measurements[1]) - total(measurements[0]) <= 20);
});

test("accepted commit -> fresh background access seals only pre-activation history; sealed reopen is metadata only", async () => {
  const x = await fixture(); let access: SessionAccess | undefined;
  try {
    ({ access } = await x.attach()); const [scope] = await access.discoverScopes(), scoped = { databasePath: access.identity.databasePath, scope };
    const owner = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected: owner };
    const boundary = ok(await x.store.readBackfillBoundary(owned)), capture = ok(await x.store.read({ ...scoped, advancementId: "accepted" }));
    assert.ok(boundary); assert.equal(boundary.setup.lookbackCutoffMs !== null, true);
    // Foreign and undiscovered handles cannot mint operation authority.
    assert.throws(() => access!.intakeHistory!({ ...scope, sessionId: "foreign" }));
    assert.throws(() => access!.intakeHistory!({ ...scope, nativeGeneration: "unissued" }));
    const stage = access.forScope(scope).createStagePolicy([]);
    assert.notEqual((await stage.guard({ action: "native_history_container_read", manifest: [], container: { bindingDigest: "a".repeat(64) } }, () => assert.fail("stage must not grant native history"))).status, "allowed");
    stage.dispose();
    // A later acquired generation must still use the original saved activation.
    const later = await x.store.acquire({ databasePath: access.identity.databasePath, locator: access.locator, nativeGeneration: "later-generation" });
    if (later.status !== "ok") assert.fail(); await access.discoverScopes();
    const result = await access.intakeHistory!(later.scope); assert.equal(result.status, "sealed"); if (result.status !== "sealed") assert.fail();
    assert.equal(result.metadata.storedEventCount, "20"); assert.equal(result.metadata.descriptor.scope.nativeGeneration, null);
    assert.equal(x.state.reads, 1); assert.equal(x.state.loads, 1);
    const excluded = await access.prepareHistoricalObserver!(later.scope);
    assert.equal(excluded.kind, "exclusions_only"); if (excluded.kind !== "exclusions_only") assert.fail();
    assert.equal(excluded.input.endOrdinal, "16"); assert.deepEqual(excluded.sources, []);
    assert.ok(excluded.dispositions.every(d => d.disposition.kind === "excluded" && d.disposition.reason === "before_lookback"));
    const entries = ok(await x.store.readSealedHistoricalEntries({ databasePath: access.identity.databasePath, scope: result.metadata.descriptor.scope,
      descriptor: result.metadata.descriptor, startOrdinal: "0", limit: 16, maxBytes: 1024 * 1024 }));
    const tail = ok(await x.store.readSealedHistoricalEntries({ databasePath: access.identity.databasePath, scope: result.metadata.descriptor.scope,
      descriptor: result.metadata.descriptor, startOrdinal: entries.nextOrdinal, limit: 16, maxBytes: 1024 * 1024 }));
    assert.equal(entries.entries.length + tail.entries.length, 20); assert.equal(tail.entries.at(-1)?.native.entryId, "old-19");
    assert.deepEqual(ok(await x.store.readBackfillBoundary(owned)), boundary);
    assert.deepEqual(ok(await x.store.read({ ...scoped, advancementId: "accepted" })), capture);
    assert.equal(ok(await x.store.readInstalledObserverProgress(owned)).revision, "0");
    assert.equal(ok(await x.store.readOwnerReflectorProgress(owned)).revision, "0");
    const bytes = await readFile(access.identity.databasePath); await access.dispose();
    const forbidden = async () => assert.fail("sealed reopen must not hydrate source, acquire or write");
    const tripwires: RuntimeStore = { ...actualStore(), read: forbidden, acquire: forbidden, page: forbidden, readSourceBound: forbidden,
      readHistoricalEntriesBound: forbidden, appendHistoricalEntries: forbidden, bindBackfillImport: forbidden, sealHistoricalImport: forbidden };
    const reopened = await x.attach(tripwires, { loadHistoryIntakeModule: forbidden }); access = reopened.access;
    assert.deepEqual(await access.intakeHistory!(reopened.scope), result);
    assert.equal(x.state.reads, 1); assert.deepEqual(await readFile(access.identity.databasePath), bytes);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("background intake reconciles actual interrupted partial append after a valid suffix grows", async () => {
  const x = await fixture(); let access: SessionAccess | undefined;
  try {
    let appends = 0;
    const interrupted: RuntimeStore = { ...x.store, async appendHistoricalEntries(request) {
      appends++; const reply = await x.store.appendHistoricalEntries(request); access!.close(); return reply;
    } };
    const first = await x.attach(interrupted); access = first.access;
    await assert.rejects(access.intakeHistory!(first.scope)); assert.equal(appends, 1); await access.dispose();
    const scoped = { databasePath: access.identity.databasePath, scope: first.scope }, owner = ok(await x.store.readMemoryOwnerBinding(scoped));
    const partial = ok(await x.store.readBackfillImport({ ...scoped, expected: owner })); assert.ok(partial);
    assert.equal(partial.storage.storedEventCount, "16"); assert.equal(partial.storage.sealed, false);
    x.events.push({ type: "message", id: "later", parentId: "terminal", timestamp: 32, message: { role: "user", content: "invented later suffix" } });
    x.f.cfg.plugins.entries["observational-memory"].config.backfill.lookbackDays = 1;
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const reopened = await x.attach(actualStore(), { config: parsed.config }); access = reopened.access;
    assert.deepEqual(await access.prepareHistoricalObserver!(reopened.scope), { kind: "not_sealed" });
    const result = await access.intakeHistory!(reopened.scope); assert.equal(result.status, "sealed");
    if (result.status !== "sealed") assert.fail(); assert.equal(result.metadata.storedEventCount, "20"); assert.equal(x.state.reads, 2);
    const saved = ok(await x.store.readBackfillImport({ ...scoped, expected: owner })); assert.ok(saved);
    assert.deepEqual(saved.originalRead, partial.originalRead); assert.deepEqual(saved.prefix, partial.prefix);
    assert.deepEqual(saved.boundary, partial.boundary); // Preserve saved lookback/config provenance, not today's proposal.
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("issued native read stays joined on cancellation or config revocation; no late writes or status", async () => {
  for (const reason of ["dispose", "disable", "identity", "window"] as const) {
    const x = await fixture(), entered = gate(), release = gate(); let access: SessionAccess | undefined;
    try {
      let writes = 0;
      const runtime: RuntimeStore = { ...x.store, async bindBackfillImport(r) { writes++; return x.store.bindBackfillImport(r); },
        async appendHistoricalEntries(r) { writes++; return x.store.appendHistoricalEntries(r); }, async sealHistoricalImport(r) { writes++; return x.store.sealHistoricalImport(r); } };
      x.sdk.loadTranscriptEvents = async function(request) { assert.equal(this, x.sdk); assert.equal(request.storePath, x.f.legacyStore); entered.release(); await release.promise; return x.events; };
      const bound = await x.attach(runtime); access = bound.access;
      const pending = access.intakeHistory!(bound.scope); const rejected = assert.rejects(pending);
      await entered.promise;
      if (reason === "disable") x.f.cfg.plugins.entries["observational-memory"].enabled = false;
      if (reason === "identity") x.f.setSession("replacement");
      if (reason === "window") assert.equal((await x.store.resetLocator({ databasePath: access.identity.databasePath, locator: access.locator })).status, "ok");
      let settled = false;
      const disposal = reason === "dispose" ? access.dispose().then(() => { settled = true; }) : undefined;
      await Promise.resolve(); assert.equal(settled, false); assert.equal(writes, 0);
      release.release(); await rejected; await disposal; assert.equal(writes, 0);
    } finally { release.release(); await access?.dispose(); await x.f.clean(); }
  }
});

test("a changed current identity or window between successful chunk writes withholds the next chunk", async () => {
  for (const reason of ["identity", "window"] as const) {
    const x = await fixture(true, 32); let access: SessionAccess | undefined;
    try {
      let appends = 0, seals = 0;
      const runtime: RuntimeStore = { ...x.store, async appendHistoricalEntries(request) {
        appends++;
        const reply = await x.store.appendHistoricalEntries(request);
        assert.equal(ok(reply).outcome, "stored");
        if (appends === 1) {
          if (reason === "identity") x.f.setSession("replacement");
          else assert.equal((await x.store.resetLocator({ databasePath: request.databasePath, locator: access!.locator })).status, "ok");
        }
        return reply;
      }, async sealHistoricalImport(request) { seals++; return x.store.sealHistoricalImport(request); } };
      const bound = await x.attach(runtime); access = bound.access;
      await assert.rejects(access.intakeHistory!(bound.scope), /^Error: OM_/);
      assert.equal(x.state.reads, 1); assert.equal(appends, 1, reason); assert.equal(seals, 0, reason);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("enabling after a live-only capture returns no boundary, without inventing activation or acquiring a source", async () => {
  const x = await fixture(false); let access: SessionAccess | undefined;
  try {
    x.f.cfg.plugins.entries["observational-memory"].config.backfill.enabled = true;
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const forbidden = async () => assert.fail("no saved activation: no source read or mutation");
    const runtime: RuntimeStore = { ...x.store, read: forbidden, acquire: forbidden, bindBackfillImport: forbidden,
      appendHistoricalEntries: forbidden, sealHistoricalImport: forbidden };
    const bound = await x.attach(runtime, { config: parsed.config, loadHistoryIntakeModule: forbidden }); access = bound.access;
    const bytes = await readFile(access.identity.databasePath);
    assert.deepEqual(await access.intakeHistory!(bound.scope), { status: "no_boundary" });
    assert.deepEqual(await readFile(access.identity.databasePath), bytes); assert.equal(x.state.reads, 0);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("off and foreground have no intake capability; stale identity, reset window and invalid provenance cannot read", async () => {
  const off = await fixture(false); let access: SessionAccess | undefined;
  try { const bound = await off.attach(); access = bound.access; assert.equal(access.intakeHistory, undefined); assert.equal(access.prepareHistoricalObserver, undefined); assert.equal(off.state.reads, 0); }
  finally { await access?.dispose(); await off.f.clean(); }
  for (const mode of ["actor", "projection", "identity", "reset", "retired", "boundary", "capture"] as const) {
    const x = await fixture(); access = undefined;
    try {
      const forged: RuntimeStore = { ...x.store, async readBackfillBoundary(r) {
        const reply = await x.store.readBackfillBoundary(r);
        if (mode === "boundary" && reply.status === "ok" && reply.result) return { ...reply, result: { ...reply.result, setup: { ...reply.result.setup, profileId: "unverified" } } };
        return reply;
      }, async read(r) {
        const reply = await x.store.read(r);
        if (mode === "capture" && reply.status === "ok" && reply.result.target) return { ...reply, result: { ...reply.result, target: { ...reply.result.target, messagesJson: "[]" } } };
        return reply;
      } };
      const bound = await x.attach(forged, mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}); access = bound.access;
      if (mode === "actor" || mode === "projection") { assert.equal(access.intakeHistory, undefined); assert.equal(access.prepareHistoricalObserver, undefined); }
      else {
        if (mode === "identity") x.f.setSession("replacement");
        if (mode === "reset") assert.equal((await x.store.resetLocator({ databasePath: access.identity.databasePath, locator: access.locator })).status, "ok");
        if (mode === "retired") await x.store.retireLocator({ databasePath: access.identity.databasePath, locator: access.locator });
        if (mode === "reset") assert.deepEqual(await access.intakeHistory!(bound.scope), { status: "no_boundary" });
        else await assert.rejects(access.intakeHistory!(bound.scope), /^Error: OM_/, mode);
      }
      assert.equal(x.state.reads, 0); assert.equal(x.state.loads, 0);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});
