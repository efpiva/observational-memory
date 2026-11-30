import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { prepareInstalledObserverCandidate, prepareStageCandidate } from "@efpiva/observational-memory/stage-candidate";
import type { CandidateSource, InstalledObserverCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import { createNativeStageWorkers } from "../workers.ts";
import type { NativeStageParams, NativeStageTool } from "../workers.ts";
import { clean, responsesTurn } from "../stage-worker-test-fixture.ts";
import { candidateManifestHash, inputHash, observePreparedInput } from "../worker-input.ts";
import { createMaintenanceInputLedger } from "../maintenance-worker-input.ts";
import { createInstalledMaintenanceReadTool } from "../installed-maintenance-read-tool.ts";
import { maintenanceDisclosureRequest } from "../policy/installed-maintenance-binding.ts";
import { deliveryHash } from "../policy/maintenance-tool-delivery-binding.ts";
import { standalonePolicyFactory } from "../policy/standalone.ts";
import { ACCEPTED_MESSAGE_PROFILE } from "./source-content.ts";
import { descriptor, ownTurn } from "./capture-data.ts";
import { canonicalHistoryJson, installedHistoryEvents } from "./installed-history-test-fixture.ts";
import { selectAcceptedBatchFields } from "./source-prepare.ts";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import type { MemoryRecord, RuntimeResult, RuntimeStore, TerminalSourceContainer } from "@efpiva/observational-memory/runtime-store";
import { actualStore, addonPath, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { createSessionAccess } from "./session-access.ts";
import { prepareSessionOwnerMaintenance } from "./session-owner-maintenance.ts";
import { collectSessionOwnerMemory } from "./session-owner-memory.ts";
import { ownerTerminalManifest } from "./session-owner-lineage.ts";
import type { OwnerMemoryNode, OwnerTerminalNode } from "./session-owner-lineage.ts";
import { createSessionHistoryPolicy } from "./session-history-policy.ts";
import { createHash } from "node:crypto";
import type { SessionAccess, SessionAccessOptions } from "./session-access.ts";
import type { HistoryIntakeSdk } from "./history-intake.ts";
import type { SessionHistoricalObserverResult } from "./session-history-observer.ts";
import { parseOmConfig } from "../config.ts";
import { createPolicyBoundary } from "../policy/boundary.ts";
import type { GuardRequest, PolicyHost, PolicyScope, InstalledMaintenanceToolDeliveryRequest } from "@efpiva/observational-memory/policy/types";
import { createInstalledExtractionDriver } from "../installed-extraction-driver.ts";
import { createInstalledMemoryDriver } from "../installed-memory-driver.ts";
import type { ServiceDriveContext } from "../service.ts";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";

function ok<T>(reply: RuntimeResult<T>): T { assert.equal(reply.status, "ok", JSON.stringify(reply)); if (reply.status !== "ok") assert.fail(); return reply.result; }
async function fixture(enabled = true, count = 20, installedLive = false, preparedSources = false) {
  const f = await captureFixture({ enabled, lookbackDays: 0.25 }), store = actualStore();
  const baseTurn = f.turn(), turn = { ...baseTurn, admission: { ...baseTurn.admission, effectiveParentId: `old-${count - 1}`, rawSeq: count, activeMessagePosition: count } };
  if (preparedSources) {
    delete (turn.messages[0] as { opaque?: unknown }).opaque;
    Object.assign(turn.messages[1], { content: [{ type:"text", text:"invented complete accepted answer" }] });
  }
  turn.terminal.rawSeq = count + 1; turn.terminal.activeMessagePosition = count + 1;
  const events = [...Array.from({ length: count }, (_, i) => ({ type: "message", id: `old-${i}`, parentId: i ? `old-${i - 1}` : null,
    timestamp: i, message: { role: "user", content: `invented old ${i}` } })),
  { type: "message", id: "user-entry", parentId: `old-${count - 1}`, timestamp: count + 10, message: turn.messages[0] },
  { type: "message", id: "terminal", parentId: "user-entry", timestamp: count + 11, message: turn.messages[1] }];
  // Synthetic owner fixtures explicitly use real installed-live storage, which
  // ordinary product capture does not yet activate when backfill is off.
  const captureStore: RuntimeStore = !enabled && installedLive ? { ...store, async capture(r) {
    const expected = ok(await store.readMemoryOwnerBinding({ databasePath: r.databasePath, scope: r.scope }));
    return store.captureTurnInstalledLive({ ...r, expected, setup: { setupId: "synthetic-live", profileId: "synthetic",
      configId: "synthetic", sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: null } });
  } } : store;
  const consumer = f.consumer(captureStore); assert.deepEqual(await consumer.commitTurn(turn), { status: "committed" }); await consumer.dispose();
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

/** A separate Rust-owned dispatch per pass, not an extraction loop or scheduler. */
async function extractionPass(binding: SessionAccess, scope: RuntimeScope, drive = createInstalledExtractionDriver()) {
  const created = loadNativeBinding(addonPath).createWorkCoordinator(1);
  assert.equal(created.status, "ok"); if (created.status !== "ok") assert.fail();
  const owner = created.coordinator;
  try {
    const wake = owner.wake(scope); assert.equal(wake.status, "ok"); if (wake.status !== "ok") assert.fail();
    const dispatch = wake.dispatches[0]; assert.ok(dispatch);
    const context: ServiceDriveContext = { dispatch, binding, access: binding.forScope(scope), signal: binding.signal,
      check() { assert.equal(binding.signal.aborted, false); },
      refresh() { const r = owner.refresh(dispatch.attempt); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.dispatch; } };
    const result = await drive(context);
    const finished = owner.finish(dispatch.attempt, result); assert.equal(finished.status, "ok");
    if (result === "failed" && finished.status === "ok") assert.deepEqual(finished.dispatches, [], "failed input never self-spins");
    return result;
  } finally { owner.close(); }
}

test("normal installed history retains the full prefix and durably excludes only validated runtime bookkeeping", async () => {
  const x = await fixture(true, 2, false, true); let access: SessionAccess | undefined;
  try {
    const inventory = installedHistoryEvents("old", x.events[2].message, x.events[3].message);
    // Same shapes as the stopped synthetic inventory, inside this fixture's frozen lookback.
    for (const e of inventory) e.timestamp = new Date().toISOString();
    x.events.splice(0, x.events.length, ...inventory as typeof x.events);
    const a = await x.attach(); access = a.access;
    const sealed = await access.intakeHistory!(a.scope);
    assert.equal(sealed.status, "sealed"); if (sealed.status !== "sealed") assert.fail();
    const framed = inventory.slice(0, 8).map(canonicalHistoryJson).join("\n") + "\n";
    assert.equal(sealed.metadata.descriptor.expectedEventCount, "8");
    assert.equal(sealed.metadata.descriptor.expectedEncodedBytes, String(Buffer.byteLength(framed)));
    assert.equal(sealed.metadata.descriptor.snapshotDigest, createHash("sha256").update(framed).digest("hex"));
    const unit = await access.prepareHistoricalObserver!(a.scope);
    assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
    const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: a.scope }));
    const described = { databasePath: access.identity.databasePath, scope: unit.input.descriptor.scope, descriptor: unit.input.descriptor, expected };
    const dispositions = inventory.slice(0, 8).map((_, i) => ({ ordinal: String(i), disposition: [1, 2, 3, 5, 7].includes(i)
      ? { kind: "excluded", reason: "runtime_bookkeeping" } : { kind: "examined" } }));
    assert.deepEqual(unit.dispositions, dispositions);
    assert.deepEqual(unit.sources.map(s => s.fields.capturedJson), [0, 4, 6].map(i => canonicalHistoryJson(inventory[i])));
    const disclosed = JSON.stringify(unit.sources);
    for (const marker of ["model-snapshot", "openclaw.system-prompt", "openclaw:bootstrap-context:full", "toolPolicy", "thinkingLevel"]) assert.equal(disclosed.includes(marker), false);
    assert.equal(unit.input.endOrdinal, "8");
    const citedRuntime = await x.store.commitInstalledHistoricalObserver({ databasePath: described.databasePath, scope: described.scope, expected,
      batchId: "cannot-cite-runtime", input: unit.input, dispositions: unit.dispositions,
      records: [priorRecord("invalid-runtime-citation", "not conversation evidence", { kind: "observation", sources: [unit.input.entries[1].source] })] });
    assert.equal(citedRuntime.status, "error", "excluded runtime bookkeeping cannot ground an observation");
    ok(await x.store.commitInstalledHistoricalObserver({ databasePath: described.databasePath, scope: described.scope, expected, batchId: "runtime-prefix", input: unit.input, dispositions: unit.dispositions, records: [] }));
    assert.deepEqual(ok(await x.store.readInstalledHistoricalDispositions({ ...described, startOrdinal: "0", limit: 16 })), dispositions);
    const retained = ok(await x.store.readSealedHistoricalEntries({ databasePath: described.databasePath, scope: described.scope, descriptor: described.descriptor, startOrdinal: "0", limit: 16, maxBytes: 2 * 1024 * 1024 }));
    assert.deepEqual(retained.entries.map(e => e.rawJson), inventory.slice(0, 8).map(canonicalHistoryJson), "excluded metadata and original messages remain intact");
    await access.dispose();
    const reopened = await x.attach(actualStore(), { loadHistoryIntakeModule: async () => assert.fail("sealed prefix must not reload") }); access = reopened.access;
    assert.deepEqual(await access.prepareHistoricalObserver!(reopened.scope), { kind: "end" });
    assert.deepEqual(ok(await actualStore().readInstalledHistoricalDispositions({ ...described, startOrdinal: "0", limit: 16 })), dispositions);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("installed intake keeps a bounded snapshot cause and writes no import for an invalid suffix", async () => {
  const x = await fixture(true, 2, false, true); let access: SessionAccess | undefined;
  try {
    const events = installedHistoryEvents("old", x.events[2].message, x.events[3].message);
    events[11].data.extra = "SECRET";
    x.events.splice(0, x.events.length, ...events as typeof x.events);
    const a = await x.attach(); access = a.access;
    await assert.rejects(access.intakeHistory!(a.scope), (error: unknown) => {
      assert.ok(error instanceof Error); assert.equal(error.message, "OM_HISTORY_INTAKE_UNAVAILABLE");
      assert.deepEqual(error.cause, { stage: "snapshot_preparation", code: "UNSUPPORTED_SOURCE" }); return true;
    });
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    assert.equal(ok(await x.store.readBackfillImport({ ...scoped, expected })), null);
  } finally { await access?.dispose(); await x.f.clean(); }
});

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
      expected, batchId: "synthetic-fragment", input: unit.input,
      records: [priorRecord("fragment-prior", "whole prior from first fragment", {kind:"observation",sources:[unit.sources[0].source]})] }));
    await access.dispose();
    let headers = 0, plans = 0;
    const runtime: RuntimeStore = { ...x.store, async readHistoricalSourceHeaders(r) { headers++; assert.equal(r.limit, 1); assert.equal(r.startOrdinal, "0"); return x.store.readHistoricalSourceHeaders(r); },
      async readHistoricalFragmentPlan(r) { plans++; assert.equal(r.ordinal, "0"); return x.store.readHistoricalFragmentPlan(r); } };
    const next = await x.attach(runtime,{loadOwnerMemorySelection:async()=>orientationNative}); access = next.access;
    const before = await readFile(access.identity.databasePath), resumed = await access.prepareHistoricalObserver!(next.scope);
    assert.equal(resumed.kind, "fragment"); if (resumed.kind !== "fragment") assert.fail();
    assert.equal(resumed.input.fragmentIndex, "1"); assert.equal(resumed.input.expectedStageRevision, "1");
    assert.deepEqual(resumed.input.plan, unit.input.plan); assert.deepEqual(resumed.input.entry, unit.input.entry);
    assert.equal(headers, 1); assert.equal(plans, 1); assert.equal(x.state.reads, 1);
    const prior=await access.prepareOwnerOrientation!(next.scope);
    assert.deepEqual(prior.selected.map(v=>[v.id,v.text]),[["fragment-prior","whole prior from first fragment"]]);
    const candidate=await orientationNative.prepareInstalledObserverCandidate({stage:"installed_observer",expected,scope:resumed.sources[0].scope,sources:resumed.sources,ownerOrientation:prior,
      provenance:{kind:"historical_snapshot",acceptance:"acceptance_unknown"},classificationMode:"not_configured",maxOutputBytes:2*1024*1024});
    assert.equal(candidate.status,"candidate"); if(candidate.status!=="candidate") assert.fail(JSON.stringify(candidate));
    assert.deepEqual(candidate.ownerOrientationBinding.identity,prior.identity);
    assert.equal(JSON.parse(candidate.body).orientation[0].text,"whole prior from first fragment");
    assert.deepEqual(candidate.recorderRequest.references.map(v=>v.kind==="source"?v.source.entryId:null),resumed.sources.map(v=>v.source.entryId));
    assert.equal(candidate.recorderRequest.references.some(v=>v.kind==="memory"),false);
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
  try { const bound = await off.attach(off.store, executionLoaders); access = bound.access; assert.equal(access.intakeHistory, undefined); assert.equal(access.prepareHistoricalObserver, undefined); assert.equal(typeof access.prepareInstalledObserverExecution, "function"); await assert.rejects(access.prepareInstalledObserverExecution!(bound.scope)); assert.equal(off.state.reads, 0); }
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
      const bound = await x.attach(forged, { ...executionLoaders, ...(mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}) }); access = bound.access;
      if (mode === "actor" || mode === "projection") { assert.equal(access.verifyInstalledExtraction, undefined); assert.equal(access.intakeHistory, undefined); assert.equal(access.prepareHistoricalObserver, undefined); assert.equal(access.prepareInstalledObserverExecution, undefined); }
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

const orientationNative = loadNativeBinding(addonPath), ownerBytes = 2 * 1024 * 1024;
function priorRecord(id: string, text: string, derivation: MemoryRecord["derivation"], labeled = false): MemoryRecord {
  const classification = labeled ? { kind: "uncertain" as const, catalogId: null, labelIds: [], basis: null, explanation: "synthetic unknown" } : { kind: "not_configured" as const };
  return { id, text, derivation, metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
    proposedClassification: classification, admittedClassification: classification, policyRevision: null, explanation: null } };
}
async function ownerSeed(x: Awaited<ReturnType<typeof fixture>>, history = false, labeled = false, texts = ["whole prior memory"], historyText = "whole historical prior") {
  const initial = await x.attach();
  const { access, scope } = initial, scoped = { databasePath: access.identity.databasePath, scope };
  try {
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    let historicalSources: readonly CandidateSource[] = [];
    if (history) {
      for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
      await access.intakeHistory!(scope);
      const unit = await access.prepareHistoricalObserver!(scope); assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
      historicalSources = unit.sources;
      ok(await x.store.commitInstalledHistoricalObserver({ ...owned, scope: unit.input.descriptor.scope, batchId: "seed-history", input: unit.input,
        dispositions: unit.dispositions, records: [priorRecord("history-prior", historyText, { kind: "observation", sources: [unit.input.entries[0].source] })] }));
      const page = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
      ok(await x.store.commitOwnerReflector({ ...scoped, batchId: "seed-history-reflection", input: page,
        records: [priorRecord("history-reflection", "whole reflection", { kind: "reflection", observationIds: ["history-prior"] })] }));
    }
    const prep = ok(await x.store.prepareInstalledObserver({ ...owned, maxBytes: ownerBytes }));
    assert.equal(prep.status, "ready"); if (prep.status !== "ready") assert.fail();
    ok(await x.store.commitInstalledObserver({ ...owned, batchId: "seed-live", input: prep.input,
      records: texts.map((text, i) => priorRecord(`live-prior-${i}`, text, { kind: "observation", sources: [prep.input.messages[0].binding.source] }, labeled)) }));
    return { ...scoped, expected, historicalSources, acceptedInput:prep.input };
  } finally { await access.dispose(); }
}

test("owner orientation feeds the actual shared Observer constructor without granting disclosure or citations", async () => {
  const x = await fixture(true,2,true,true); let access:SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x,true,false,[" accepted whole\n", "second accepted whole"]);
    const a = await x.attach(x.store,{loadOwnerMemorySelection:async()=>orientationNative}); access=a.access;
    const prior = await access.prepareOwnerOrientation!(a.scope), before = await readFile(owned.databasePath);
    const acceptedMessages=owned.acceptedInput.messages;
    const selection = await selectAcceptedBatchFields(orientationNative,ACCEPTED_MESSAGE_PROFILE,acceptedMessages.map(m=>({sourceId:m.binding.source.entryId,rawJson:m.rawJson})));
    assert.equal(selection.status,"selected_fields"); if(selection.status!=="selected_fields") assert.fail();
    const acceptedSources = selection.sources.map((fields,i):CandidateSource=>({fields,scope:{...owned.acceptedInput.scope,nativeGeneration:owned.acceptedInput.scope.nativeGeneration??undefined},source:acceptedMessages[i].binding.source,classification:{kind:"not_configured"}}));
    const raw = createRequire(import.meta.url)(addonPath) as {prepareStageCandidate(wire:string):Promise<string>;inspectJson(wire:string):Promise<string>};
    let previous:Extract<Awaited<ReturnType<typeof orientationNative.prepareInstalledObserverCandidate>>,{status:"candidate"}> | undefined;
    for (const sources of [owned.historicalSources,acceptedSources]) {
      const historical=sources[0].scope.nativeGeneration===undefined;
      const request:InstalledObserverCandidateRequest = {stage:"installed_observer",expected:owned.expected,scope:sources[0].scope,sources,ownerOrientation:prior,classificationMode:"not_configured",maxOutputBytes:ownerBytes,
        ...(historical ? {provenance:{kind:"historical_snapshot",acceptance:"acceptance_unknown"}} : {})};
      let wire="";
      const candidate=await prepareInstalledObserverCandidate(w=>{wire=w;return raw.prepareStageCandidate(w);},request,w=>raw.inspectJson(w));
      assert.equal(candidate.status,"candidate"); if(candidate.status!=="candidate") assert.fail(JSON.stringify(candidate));
      assert.equal(candidate.wireVersion,2); assert.equal(candidate.inputAccounting,"constructed_candidate_only");
      assert.notEqual(candidateManifestHash(candidate), inputHash(JSON.stringify(candidate.inputInventory)));
      assert.notEqual(candidateManifestHash({ ...candidate, ownerOrientationBinding: { ...candidate.ownerOrientationBinding, selected: [] } }), candidateManifestHash(candidate));
      assert.deepEqual(candidate.ownerOrientationBinding.identity,prior.identity);
      assert.deepEqual(candidate.ownerOrientationBinding.selected.map(v=>v.headerBinding),prior.selected.map(v=>v.headerBinding));
      assert.ok(candidate.ownerOrientationBinding.selected.every(v=>v.role==="owner_orientation"&&!v.citable));
      const body=JSON.parse(candidate.body);
      assert.deepEqual(body.orientation,prior.selected.map(v=>({id:v.id,recordKind:v.recordKind,text:v.text,contentDigest:v.headerBinding.payloadDigest,sourceTime:v.sourceTime,eventTime:v.eventTime,importance:v.importance,classification:v.classification})));
      assert.equal(candidate.body.includes("hostNamespace"),false); assert.equal(candidate.body.includes("headerBinding"),false);
      assert.deepEqual(candidate.inputInventory.map(v=>[v.role,v.id,v.scope.nativeGeneration]),sources.map(s=>["source",s.source.entryId,s.scope.nativeGeneration]));
      assert.deepEqual(candidate.recorderRequest.references.map(v=>v.kind==="source"?v.source.entryId:null),sources.map(s=>s.source.entryId));
      const recorder=await orientationNative.createRecorder(candidate.recorderRequest); assert.equal(recorder.status,"created"); if(recorder.status!=="created") assert.fail();
      try { assert.equal((await recorder.recorder.preflight(sources.map(s=>s.source.entryId))).status,"ok"); assert.equal((await recorder.recorder.preflight(prior.selected.map(v=>v.id))).status,"error"); }
      finally { recorder.recorder.abandon(); }
      const legacy={stage:"observer" as const,scope:request.scope,sources,orientation:[],classificationMode:request.classificationMode,maxOutputBytes:ownerBytes,...(request.provenance?{provenance:request.provenance}:{})};
      const base=await orientationNative.prepareStageCandidate(legacy); assert.equal(base.status,"candidate"); if(base.status!=="candidate") assert.fail();
      assert.equal(candidate.systemPrompt,base.systemPrompt); assert.deepEqual(candidate.tools,base.tools);
      if(previous) {assert.equal(candidate.systemPrompt,previous.systemPrompt);assert.deepEqual(candidate.tools,previous.tools);assert.deepEqual(candidate.ownerOrientationBinding,previous.ownerOrientationBinding);} previous=candidate;
      const empty=await orientationNative.prepareInstalledObserverCandidate({...request,ownerOrientation:{...prior,selected:[]}}); assert.equal(empty.status,"candidate"); if(empty.status!=="candidate") assert.fail();
      assert.deepEqual(empty.ownerOrientationBinding,{purpose:"bounded_orientation",identity:prior.identity,selected:[]});
      const emptyReply=JSON.parse(JSON.stringify(empty)); delete emptyReply.ownerOrientationBinding;
      assert.deepEqual(await prepareInstalledObserverCandidate(()=>JSON.stringify(emptyReply),{...request,ownerOrientation:{...prior,selected:[]}},w=>raw.inspectJson(w)),{wireVersion:1,status:"error",code:"INVALID_REPLY"});
      assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,ownerOrientation:{...prior,selected:[...prior.selected,prior.selected[0]]}}),{wireVersion:1,status:"error",code:"DUPLICATE_REFERENCE"});
      assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,ownerOrientation:{...prior,selected:[{...prior.selected[0],id:sources[0].source.entryId}]}}),{wireVersion:1,status:"error",code:"DUPLICATE_REFERENCE"});
      assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,classificationMode:"required"}),{wireVersion:1,status:"error",code:"UNSUPPORTED_POLICY"});
      assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,expected:{...owned.expected,activeWindow:"2"}}),{wireVersion:1,status:"error",code:"FOREIGN_SCOPE"});
      assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,scope:{...request.scope,lineageId:"foreign"}}),{wireVersion:1,status:"error",code:"FOREIGN_SCOPE"});
      const valid=JSON.parse(await raw.prepareStageCandidate(wire));
      for(const mutate of [
        (r:any)=>{r.ownerOrientationBinding.identity.cut="0";},(r:any)=>{r.ownerOrientationBinding.selected.reverse();},
        (r:any)=>{r.ownerOrientationBinding.selected[0].headerBinding.integrityDigest="a".repeat(64);},
        (r:any)=>{const b=JSON.parse(r.body);b.orientation[0].text="changed";r.body=JSON.stringify(b);},
        (r:any)=>{const b=JSON.parse(r.body);b.sourceFields.sources[0].fields[0].valueJson='"substituted"';r.body=JSON.stringify(b);},
        (r:any)=>{r.inputInventory.reverse();}, (r:any)=>{r.inputInventory[0].contentDigest="substituted";}, (r:any)=>{r.recorderRequest.references.push({kind:"memory",id:prior.selected[0].id,scope:r.recorderRequest.scope,recordKind:"observation"});},
      ]) { const changed=structuredClone(valid);mutate(changed);changed.requestBytes=Buffer.byteLength(changed.systemPrompt)+Buffer.byteLength(changed.body)+Buffer.byteLength(JSON.stringify(changed.tools));
        assert.deepEqual(await prepareInstalledObserverCandidate(()=>JSON.stringify(changed),request,w=>raw.inspectJson(w)),{wireVersion:1,status:"error",code:"INVALID_REPLY"}); }
      assert.deepEqual(await prepareStageCandidate(()=>JSON.stringify(valid),legacy),{wireVersion:1,status:"error",code:"INVALID_REPLY"});
      const mixed={...JSON.parse(wire),orientation:[]}; assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify(mixed))).code,"INVALID_REQUEST");
      const downgrade={...JSON.parse(wire),wireVersion:1}; assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify(downgrade))).code,"INCOMPATIBLE_WIRE");
      if(historical) {const missing=JSON.parse(wire);delete missing.provenance;assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify(missing))).code,"INVALID_REQUEST");}
      if(historical) assert.deepEqual(await orientationNative.prepareInstalledObserverCandidate({...request,provenance:undefined} as any),{wireVersion:1,status:"error",code:"INVALID_REQUEST"});
    }
    assert.deepEqual(await readFile(owned.databasePath),before);
  } finally {await access?.dispose();await x.f.clean();}
});

test("owner orientation: real shared historical and accepted prior memory is whole, ordered, protected and read-only; live-only works with backfill off", async () => {
  for (const history of [true, false]) {
    const x = await fixture(history, 2, true); let access: SessionAccess | undefined;
    try {
      const empty = await x.attach(x.store, { loadOwnerMemorySelection: async () => orientationNative }); access = empty.access;
      const baseline = await readFile(access.identity.databasePath);
      assert.deepEqual((await access.prepareOwnerOrientation!(empty.scope)).selected, []);
      assert.deepEqual(await readFile(access.identity.databasePath), baseline);
      await access.dispose();
      const owned = await ownerSeed(x, history, false, ["accepted whole", "second accepted whole"]);
      let bodyReads = 0, snapshots = 0;
      const runtime: RuntimeStore = { ...x.store,
        async readOwnerActiveMemorySnapshot(r) { snapshots++; return x.store.readOwnerActiveMemorySnapshot(r); },
        async readOwnerRecordBound(r) { bodyReads++; assert.equal(r.scope.nativeGeneration, owned.scope.nativeGeneration); return x.store.readOwnerRecordBound(r); },
        readSourceBound: async () => assert.fail("no accepted source hydration"), readHistoricalEntriesBound: async () => assert.fail("no historical hydration"),
        readRecordBound: async () => assert.fail("not a generation-specific body grant"), read: async () => assert.fail("no terminal payload"),
      };
      const a = await x.attach(runtime, { loadOwnerMemorySelection: async () => ({ async selectOwnerMemoryOrientation(r) {
        assert.equal(r.maxRecords, 64); assert.equal(r.maxTextBytes, 65536);
        assert.equal(r.bodies.length, r.snapshot.active.length);
        return orientationNative.selectOwnerMemoryOrientation(r);
      } }) }); access = a.access;
      const before = await readFile(owned.databasePath), prior = await access.prepareOwnerOrientation!(a.scope);
      assert.deepEqual(prior.selected.map(p => p.id), history ? ["history-prior", "live-prior-0", "live-prior-1", "history-reflection"] : ["live-prior-0", "live-prior-1"]);
      assert.deepEqual(prior.selected.map(p => p.text), history ? ["whole historical prior", "accepted whole", "second accepted whole", "whole reflection"] : ["accepted whole", "second accepted whole"]);
      assert.equal(prior.identity.window, owned.expected.activeWindow); assert.deepEqual(prior.identity.owner, owned.expected.owner);
      assert.ok(!("scope" in prior.identity)); assert.ok(prior.selected.every(p => !("lineage" in p) && !("record" in p) && p.classification.kind === "not_configured"));
      assert.equal(snapshots, 1); assert.equal(bodyReads, history ? 4 : 2);
      assert.deepEqual(await readFile(owned.databasePath), before);
      assert.throws(() => access!.prepareOwnerOrientation!({ ...a.scope, nativeGeneration: "foreign" }));
      assert.throws(() => access!.prepareOwnerOrientation!({ ...a.scope, lineageId: "foreign" }));
      if (!history) assert.equal(x.state.reads, 0);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("owner orientation: unsupported admission denies before body I/O; no selector means no capability and foreground never receives it", async () => {
  const x = await fixture(false, 20, true); let access: SessionAccess | undefined;
  try {
    await ownerSeed(x, false, true);
    let bodies = 0;
    const runtime: RuntimeStore = { ...x.store, async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); } };
    for (const mode of ["absent", "actor", "projection", "service"] as const) {
      const a = await x.attach(runtime, { ...(mode === "absent" ? {} : { loadOwnerMemorySelection: async () => orientationNative }),
        ...(mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}) }); access = a.access;
      if (mode === "service") await assert.rejects(access.prepareOwnerOrientation!(a.scope));
      else assert.equal(access.prepareOwnerOrientation, undefined);
      await access.dispose();
    }
    assert.equal(bodies, 0);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner orientation: closed, reset, stale identity and malformed body withhold all output; disposal joins the issued read", async () => {
  for (const phase of ["close", "reset", "identity", "config", "body", "missing", "snapshot"] as const) {
    const x = await fixture(false, 20, true); let access: SessionAccess | undefined;
    try {
      const owned = await ownerSeed(x, false, false, ["first", "second"]), entered = gate(), release = gate(); let bodies = 0, selected = 0;
      const a = await x.attach({ ...x.store,
        async readOwnerActiveMemorySnapshot(r) { const result = await x.store.readOwnerActiveMemorySnapshot(r);
          return phase === "snapshot" && result.status === "ok" ? { ...result, result: { ...result.result, window: "2" } } : result; },
        async readOwnerRecordBound(r) {
          bodies++; const result = await x.store.readOwnerRecordBound(r);
          if (phase === "body" && result.status === "ok" && result.result) return { ...result, result: { ...result.result, record: { ...result.result.record, text: "corrupt" } } };
          if (phase === "missing" && result.status === "ok") return { ...result, result: null };
          if (["close", "reset", "identity"].includes(phase)) { entered.release(); await release.promise; }
          return result;
        },
      }, { loadOwnerMemorySelection: async () => ({ async selectOwnerMemoryOrientation(r) {
        selected++; const result = await orientationNative.selectOwnerMemoryOrientation(r);
        if (phase === "config") x.f.cfg.plugins.entries["observational-memory"].config.observer = { batchMaxTokens: 1 };
        return result;
      } }) }); access = a.access;
      const before = await readFile(owned.databasePath), pending = access.prepareOwnerOrientation!(a.scope), rejected = assert.rejects(pending);
      if (["close", "reset", "identity"].includes(phase)) {
        await entered.promise;
        let disposed: Promise<void> | undefined, joined = false;
        if (phase === "close") { disposed = access.dispose().then(() => { joined = true; }); await Promise.resolve(); assert.equal(joined, false); }
        if (phase === "reset") assert.equal((await x.store.resetLocator({ databasePath: owned.databasePath, locator: access.locator })).status, "ok");
        if (phase === "identity") x.f.setSession("replacement");
        release.release(); await disposed;
      }
      await rejected;
      assert.equal(bodies, phase === "snapshot" ? 0 : phase === "config" ? 2 : 1);
      assert.equal(selected, phase === "config" ? 1 : 0);
      if (phase !== "reset") assert.deepEqual(await readFile(owned.databasePath), before);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

// Exercise the exact operation independently of the service host's matching grant.
test("owner-record policy binding validates all owner dimensions and integrity, exact invoker context, and both authorities before effect", async () => {
  const x = await fixture(false, 20, true); let access: SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x), a = await x.attach(); access = a.access;
    const snapshot = ok(await x.store.readOwnerActiveMemorySnapshot({ databasePath: owned.databasePath, scope: a.scope, owner: owned.expected.owner, window: owned.expected.activeWindow, upperRevision: null }));
    const request = { action: "owner_record_read" as const, manifest: [], ownerRecord: { owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut, header: snapshot.active[0].header } };
    const scope: PolicyScope = { ...a.scope, nativeGeneration: a.scope.nativeGeneration ?? undefined };
    let allow = true, effects = 0;
    const host: PolicyHost = { apiVersion: 3,
      resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "observational-memory" }),
      authorizeAccess: () => ({ status: allow ? "allowed" : "denied" }), attachExposure: () => ({ status: "denied" }),
      resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
    const made = createPolicyBoundary(scope, host); assert.equal(made.status, "allowed"); if (made.status !== "allowed") assert.fail();
    try {
      assert.equal((await made.value.guard(request, () => { effects++; })).status, "allowed");
      allow = false; assert.equal((await made.value.guard(request, () => { effects++; })).status, "denied"); allow = true;
      for (const key of Object.keys(snapshot.owner)) {
        const bad = structuredClone(request); (bad.ownerRecord.owner as unknown as Record<string, string>)[key] = "foreign";
        assert.equal((await made.value.guard(bad, () => { effects++; })).status, "invalid", key);
      }
      for (const mutate of [
        (r: any) => { r.ownerRecord.header.integrityDigest = "0".repeat(64); },
        (r: any) => { r.ownerRecord.header.payloadDigest = "om-record-payload-v1-sha256:" + "0".repeat(64); },
        (r: any) => { r.ownerRecord.cut = "0"; },
        (r: any) => { r.ownerRecord.window = "0"; },
        (r: any) => { r.ownerRecord.owner.nativeGeneration = "fiction"; },
        (r: any) => { r.proposed = { kind: "not_configured" }; },
        (r: any) => { r.ownerRecord.extra = true; },
        (r: any) => { r.manifest = [{ kind: "observation", id: "foreign", scope: { ...scope, nativeGeneration: "other" }, contentDigest: "x", classification: { kind: "not_configured" } }]; },
      ]) {
        const bad = structuredClone(request); mutate(bad);
        assert.equal((await made.value.guard(bad as GuardRequest, () => { effects++; })).status, "invalid");
      }
      (scope as { nativeGeneration?: string }).nativeGeneration = "changed";
      assert.equal((await made.value.guard(request, () => { effects++; })).status, "stale");
      assert.equal(effects, 1);
    } finally { made.value.dispose(); }
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner orientation: complete-view cumulative budget stops hydration before the tail and never selects a partial view", async () => {
  const x = await fixture(true, 20); let access: SessionAccess | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const a = await x.attach(); access = a.access; await access.intakeHistory!(a.scope);
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    for (let i = 0; i < 20; i++) {
      const unit: SessionHistoricalObserverResult = await access.prepareHistoricalObserver!(a.scope); assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
      // Each commit/body fits its own canonical bound; the complete view does not.
      const input = { ...unit.input, entries: [unit.input.entries[0]], endOrdinal: String(i + 1), limit: 1 };
      const record = priorRecord(`large-${i}`, "small selected text", { kind: "observation", sources: [input.entries[0].source] });
      ok(await x.store.commitInstalledHistoricalObserver({ ...scoped, scope: input.descriptor.scope, expected, batchId: `large-${i}`, input,
        dispositions: [{ ordinal: String(i), disposition: { kind: "examined" } }], records: [{ ...record, metadata: { ...record.metadata, explanation: "x".repeat(480000) } }] }));
    }
    await access.dispose(); let bodies = 0, selected = 0;
    const next = await x.attach({ ...x.store, async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); } },
      { loadOwnerMemorySelection: async () => ({ async selectOwnerMemoryOrientation(r) { selected++; return orientationNative.selectOwnerMemoryOrientation(r); } }) }); access = next.access;
    const before = await readFile(scoped.databasePath);
    await assert.rejects(access.prepareOwnerOrientation!(next.scope));
    assert.ok(bodies > 1 && bodies < 20, `stopped after ${bodies} of 20`); assert.equal(selected, 0);
    assert.deepEqual(await readFile(scoped.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner pressure: complete actual-addon mixed memory exceeds bounded orientation, counts rendering overhead and only strictly exceeds the configured trigger", async () => {
  const x = await fixture(true, 2, true); let access: SessionAccess | undefined;
  try {
    // The accepted batch fills orientation's existing 64 KiB text subset.
    // Historical observation and reflection stay active but are not selected.
    const liveTexts = ["a".repeat(32768), "b".repeat(32768)], historicalText = "c".repeat(60000);
    const owned = await ownerSeed(x, true, false, liveTexts, historicalText);
    let bodies = 0, snapshots = 0, renders = 0;
    const runtime: RuntimeStore = { ...x.store,
      async readOwnerActiveMemorySnapshot(r) { snapshots++; return x.store.readOwnerActiveMemorySnapshot(r); },
      async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); },
      readSourceBound: async () => assert.fail("no accepted source hydration"),
      readHistoricalEntriesBound: async () => assert.fail("no historical hydration"),
      read: async () => assert.fail("no raw source hydration"),
      prepareOwnerReflector: async () => assert.fail("no maintenance/stage dispatch"),
      prepareInstalledObserver: async () => assert.fail("no stage dispatch"),
    };
    const a = await x.attach(runtime, { loadOwnerMemorySelection: async () => orientationNative,
      loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(input) {
        renders++; assert.equal(input.bodies.length, 4); assert.equal(input.snapshot.active.length, 4);
        assert.deepEqual(new Set(input.snapshot.active.map(v => v.bounds.end.segment)), new Set(["history", "accepted"]));
        assert.deepEqual(new Set(input.bodies.map(v => v.header.kind)), new Set(["observation", "reflection"]));
        return orientationNative.renderOwnerCurrentMemory(input);
      } }) }); access = a.access;
    const before = await readFile(owned.databasePath), prior = await access.prepareOwnerOrientation!(a.scope);
    assert.deepEqual(prior.selected.map(v => v.id), ["live-prior-0", "live-prior-1"]);
    bodies = 0; snapshots = 0;
    const measured = await access.readOwnerMemoryPressure!(a.scope);
    assert.equal(snapshots, 1); assert.equal(bodies, 4); assert.equal(renders, 1);
    assert.equal(measured.recordCount, 4); assert.deepEqual(measured.identity, prior.identity);
    const textBytes = Buffer.byteLength(liveTexts.join("") + historicalText + "whole reflection");
    assert.ok(measured.emittedBytes > textBytes, "renderer overhead, not raw text alone");
    assert.equal(measured.estimatedTokens, Math.ceil(measured.emittedBytes / 4));
    const orientationTokens = Math.ceil(prior.selected.reduce((n, v) => n + Buffer.byteLength(v.text), 0) / 4);
    assert.equal(orientationTokens, 16384);
    assert.ok(measured.estimatedTokens > 30000, "the large omitted historical record contributes to actual full pressure");
    assert.ok(orientationTokens < measured.estimatedTokens - 1);
    assert.deepEqual(Object.keys(measured).sort(), ["identity", "recordCount", "emittedBytes", "estimatedTokens", "rendererVersion", "estimatorVersion", "pressureTokens", "targetTokens", "underPressure"].sort());
    assert.ok(Object.isFrozen(measured)); assert.ok(Object.isFrozen(measured.identity)); assert.ok(Object.isFrozen(measured.identity.owner));
    assert.equal(measured.rendererVersion, "om-owner-memory-jsonl-v1"); assert.equal(measured.estimatorVersion, "utf8-ceil-div4-v1");
    assert.throws(() => access!.readOwnerMemoryPressure!({ ...a.scope, nativeGeneration: "foreign" }));
    assert.throws(() => access!.readOwnerMemoryPressure!({ ...a.scope, lineageId: "undiscovered" }));
    await access.dispose();
    for (const delta of [0, -1, 1]) {
      const pressureTokens = measured.estimatedTokens + delta, targetTokens = 1;
      x.f.cfg.plugins.entries["observational-memory"].config.memory = { pressureTokens, targetTokens };
      const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
      const next = await x.attach(runtime, { config: parsed.config, loadOwnerMemoryRendering: async () => orientationNative }); access = next.access;
      bodies = 0; snapshots = 0;
      const result = await access.readOwnerMemoryPressure!(next.scope);
      assert.equal(result.estimatedTokens, measured.estimatedTokens); assert.deepEqual(result.identity, measured.identity);
      assert.equal(result.pressureTokens, pressureTokens); assert.equal(result.targetTokens, targetTokens);
      assert.equal(result.underPressure, delta < 0); assert.ok(result.estimatedTokens > result.targetTokens);
      assert.equal(bodies, 4); assert.equal(snapshots, 1);
      await access.dispose();
    }
    assert.deepEqual(await readFile(owned.databasePath), before, "no writes, stage or cursor movement");
    assert.equal(x.state.reads, 1, "only the synthetic setup fetched historical source");
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner pressure: actual-addon empty rendering never triggers, missing binding and foreground have no capability; protected labels refuse before hydration", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    x.f.cfg.plugins.entries["observational-memory"].config.memory = { pressureTokens: 1, targetTokens: 1 };
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const a = await x.attach(x.store, { config: parsed.config, loadOwnerMemoryRendering: async () => orientationNative }); access = a.access;
    const before = await readFile(access.identity.databasePath), empty = await access.readOwnerMemoryPressure!(a.scope);
    assert.equal(empty.recordCount, 0); assert.ok(empty.estimatedTokens > 1, "even empty renderer has overhead"); assert.equal(empty.underPressure, false);
    assert.deepEqual(await readFile(access.identity.databasePath), before); await access.dispose();
    // Restore setup settings before using the existing seed fixture.
    delete x.f.cfg.plugins.entries["observational-memory"].config.memory;
    await ownerSeed(x, false, true);
    let bodies = 0, renders = 0;
    const runtime: RuntimeStore = { ...x.store, async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); } };
    for (const mode of ["absent", "actor", "projection", "service"] as const) {
      const next = await x.attach(runtime, { ...(mode === "absent" ? {} : { loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(input) {
        renders++; return orientationNative.renderOwnerCurrentMemory(input);
      } }) }), ...(mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}) }); access = next.access;
      const baseline = await readFile(access.identity.databasePath);
      if (mode === "service") await assert.rejects(access.readOwnerMemoryPressure!(next.scope));
      else assert.equal(access.readOwnerMemoryPressure, undefined);
      assert.deepEqual(await readFile(access.identity.databasePath), baseline); await access.dispose();
    }
    assert.equal(bodies, 0); assert.equal(renders, 0); assert.equal(x.state.reads, 0);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner pressure: missing, malformed, incomplete or native-refused views never become below-pressure results", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x, false, false, ["first", "second"]);
    for (const mode of ["missing", "body", "snapshot", "native", "partial", "identity", "digest"] as const) {
      let renders = 0;
      const next = await x.attach({ ...x.store,
        async readOwnerActiveMemorySnapshot(r) {
          const reply = await x.store.readOwnerActiveMemorySnapshot(r);
          return mode === "snapshot" && reply.status === "ok" ? { ...reply, result: { ...reply.result, window: "2" } } : reply;
        },
        async readOwnerRecordBound(r) {
          const reply = await x.store.readOwnerRecordBound(r);
          if (reply.status !== "ok") return reply;
          if (mode === "missing") return { ...reply, result: null };
          if (mode === "body" && reply.result) return { ...reply, result: { ...reply.result, record: { ...reply.result.record, text: "corrupt" } } };
          return reply;
        },
      }, { loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(input) {
        renders++;
        if (mode === "native") return { wireVersion: 1, status: "error", code: "CANNOT_FIT" };
        if (mode === "partial") return orientationNative.renderOwnerCurrentMemory({ ...input, bodies: input.bodies.slice(1) });
        const rendered = await orientationNative.renderOwnerCurrentMemory(input);
        if (mode === "identity" && rendered.status === "owner_rendered") return { ...rendered, result: { ...rendered.result, identity: { ...rendered.result.identity, cut: "0" } } };
        if (mode === "digest" && rendered.status === "owner_rendered") return { ...rendered, result: { ...rendered.result, identity: { ...rendered.result.identity, snapshotDigest: "0".repeat(64) } } };
        return rendered;
      } }) }); access = next.access;
      const before = await readFile(owned.databasePath);
      await assert.rejects(access.readOwnerMemoryPressure!(next.scope));
      assert.equal(renders, ["native", "partial", "identity", "digest"].includes(mode) ? 1 : 0);
      assert.deepEqual(await readFile(owned.databasePath), before); await access.dispose();
    }
    assert.equal(x.state.reads, 0);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("owner pressure: renews authority after rendering and disposal joins the issued operation", async () => {
  for (const mode of ["close", "reset", "identity", "config"] as const) {
    const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
    try {
      const owned = await ownerSeed(x), entered = gate(), release = gate();
      const next = await x.attach(x.store, { loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(input) {
        const result = await orientationNative.renderOwnerCurrentMemory(input); entered.release(); await release.promise; return result;
      } }) }); access = next.access;
      const pending = access.readOwnerMemoryPressure!(next.scope), rejected = assert.rejects(pending);
      await entered.promise;
      let disposed: Promise<void> | undefined, joined = false;
      if (mode === "close") { disposed = access.dispose().then(() => { joined = true; }); await Promise.resolve(); assert.equal(joined, false); }
      if (mode === "reset") assert.equal((await x.store.resetLocator({ databasePath: owned.databasePath, locator: access.locator })).status, "ok");
      if (mode === "identity") x.f.setSession("replacement");
      if (mode === "config") x.f.cfg.plugins.entries["observational-memory"].config.memory = { pressureTokens: 1, targetTokens: 1 };
      release.release(); await rejected; await disposed;
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

const executionLoaders = {
  loadOwnerMemorySelection: async () => orientationNative,
  loadInstalledObserverCandidate: async () => orientationNative,
  loadInstalledReflectorCandidate: async () => orientationNative,
};
function installedWorker(x: Awaited<ReturnType<typeof fixture>>, opts: {
  afterRun?: () => void | Promise<void>; beforeWorkspace?: () => void; empty?: boolean; noSubmission?: boolean;
  binding?: Pick<ReturnType<typeof loadNativeBinding>, "prepareStageCandidate" | "createRecorder">;
} = {}) {
  const calls: NativeStageParams[] = [], retained: NativeStageTool[][] = [];
  x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
  const worker = createNativeStageWorkers({ config: x.f.config, binding: opts.binding ?? orientationNative,
    signal: x.f.controller.signal, environment: target,
    host: { profileApi: x.f.api, currentConfig: x.f.host.currentConfig,
      resolveDefaultModelForAgent: p => x.f.api.runtime.modelConfig.resolveDefaultModelForAgent(p),
      resolveAgentWorkspaceDir() { opts.beforeWorkspace?.(); return "/synthetic/worker"; },
      async runEmbeddedAgent(p) {
        calls.push(p);
        const tools = worker.toolFactory(p); assert.ok(tools); retained.push(tools);
        const event = { runId: p.runId, sessionId: p.sessionId, provider: p.provider, model: p.model,
          systemPrompt: p.extraSystemPrompt, prompt: p.prompt, historyMessages: [], imagesCount: 0, tools };
        worker.inputObserver(event, p); responsesTurn(p, worker, 1);
        const body = JSON.parse(p.prompt), reflector = body.stage === "reflector";
        const sourceId = reflector ? body.observations[0].id : body.sourceFields.sources[0].sourceId;
        assert.deepEqual(p.toolsAllow, reflector ? ["validate_supporting_observation_ids", "record_reflections"] : ["validate_source_entry_ids", "record_observations"]);
        assert.equal(p.terminalReplyExpectation, "optional");
        assert.equal((await tools[0].execute("source", { ids: [sourceId] })).details && true, true);
        // Owner prior is context only, never citable through the fixed recorder.
        if (body.orientation.length) assert.equal((await tools[0].execute("owner", { ids: [body.orientation[0].id] })).content[0].text.includes('"status":"error"'), true);
        if (!opts.noSubmission) await tools[1].execute("record", { outcome: "complete", records: opts.empty ? [] : [{ text: "Synthetic unadmitted extraction", importance: "high",
          proposedClassification: { state: "not_configured" }, ...(reflector ? { supportingObservationIds: body.observations.map((v: { id: string }) => v.id) } : { sourceEntryIds: [sourceId] }) }] });
        responsesTurn(p, worker, 2);
        await opts.afterRun?.(); return clean(p, event, tools);
      } },
  });
  return { worker, calls, retained };
}

async function seedExecutionPrior(x: Awaited<ReturnType<typeof fixture>>) {
  for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
  const a = await x.attach();
  try {
    await a.access.intakeHistory!(a.scope);
    const unit = await a.access.prepareHistoricalObserver!(a.scope); if (unit.kind !== "whole") assert.fail();
    const input = { ...unit.input, entries: [unit.input.entries[0]], endOrdinal: "1", limit: 1 };
    const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: a.access.identity.databasePath, scope: a.scope }));
    ok(await x.store.commitInstalledHistoricalObserver({ databasePath: a.access.identity.databasePath, scope: input.descriptor.scope, expected,
      input, dispositions: [unit.dispositions[0]], batchId: "synthetic-execution-prior",
      records: ["prior one", "prior two"].map((text, i) => priorRecord(`execution-prior-${i}`, text, { kind: "observation", sources: [input.entries[0].source] })) }));
  } finally { await a.access.dispose(); }
}

test("installed service-prepared sealed work reaches the shared actual-addon worker with separate owner disclosure and no advancement", async () => {
  const x = await fixture(true, 3, true, true); let access: SessionAccess | undefined;
  let runner: ReturnType<typeof installedWorker> | undefined;
  try {
    await seedExecutionPrior(x);
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    const a = await x.attach(x.store, executionLoaders); access = a.access;
    await access.intakeHistory!(a.scope);
    const before = await readFile(access.identity.databasePath);
    const prepared = await access.prepareInstalledObserverExecution!(a.scope);
    assert.equal(prepared.kind, "prepared"); if (prepared.kind !== "prepared") assert.fail();
    const ticket = prepared.prepared;
    assert.deepEqual(Reflect.ownKeys(ticket), []);
    assert.deepEqual(Object.getOwnPropertyNames(Object.getPrototypeOf(ticket)).sort(), ["constructor", "dispose"]);
    assert.equal(Object.isFrozen(ticket), true);
    runner = installedWorker(x);
    assert.deepEqual(await runner.worker.runInstalledObserver(ticket, { route: { provider: "synthetic", model: "other" } } as any), { status: "error", code: "INVALID_REQUEST" });
    const result = await runner.worker.runInstalledObserver(ticket);
    assert.equal(result.status, "finished", JSON.stringify(result)); if (result.status !== "finished") assert.fail();
    assert.equal(result.result.status, "draft"); if (result.result.status !== "draft") assert.fail();
    assert.equal(result.result.records.length, 1);
    assert.ok("sources" in result.result.records[0]);
    const sent = JSON.parse(runner.calls[0].prompt);
    assert.deepEqual(result.result.records[0].sources.map(s => s.entryId), [sent.sourceFields.sources[0].sourceId]);
    assert.deepEqual(sent.orientation.map((v: { id: string }) => v.id), ["execution-prior-0", "execution-prior-1"]);
    assert.equal(runner.calls[0].provider, "synthetic"); assert.equal(runner.calls[0].model, "synthetic");
    assert.equal(result.preparedInput.profile, "openclaw-2026.11.5-installed-observer-input-v1");
    assert.equal(result.responses.calls, 2); assert.equal(runner.calls.length, 1);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
    assert.deepEqual(await runner.worker.runInstalledObserver(ticket), { status: "error", code: "POLICY_REFUSED" });
    ticket.dispose(); ticket.dispose();
  } finally { await runner?.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("unused installed ticket disposal is one-shot and prevents any worker execution", async () => {
  const x = await fixture(true, 2); let access: SessionAccess | undefined;
  let runner: ReturnType<typeof installedWorker> | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    const a = await x.attach(x.store, executionLoaders); access = a.access; await access.intakeHistory!(a.scope);
    const prepared = await access.prepareInstalledObserverExecution!(a.scope); if (prepared.kind !== "prepared") assert.fail();
    const before = await readFile(access.identity.databasePath);
    prepared.prepared.dispose(); prepared.prepared.dispose();
    runner = installedWorker(x);
    assert.deepEqual(await runner.worker.runInstalledObserver(prepared.prepared), { status: "error", code: "POLICY_REFUSED" });
    assert.equal(runner.calls.length, 0);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await runner?.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const phase of ["closed", "pre-dispatch", "before-return", "route", "source-header"] as const) test(`installed authority ${phase}: no stale draft and no pre-dispatch host issue`, async () => {
  const x = await fixture(true, 2, true, true); let access: SessionAccess | undefined;
  let runner: ReturnType<typeof installedWorker> | undefined;
  try {
    await seedExecutionPrior(x);
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    let changed = false;
    x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    const a = await x.attach({ ...x.store, async readHistoricalSourceHeaders(r) {
      const result = await x.store.readHistoricalSourceHeaders(r);
      return changed && phase === "source-header" && result.status === "ok" ? { ...result, result: { ...result.result, headers: [] } } : result;
    } }, executionLoaders); access = a.access; await access.intakeHistory!(a.scope);
    const prepared = await access.prepareInstalledObserverExecution!(a.scope); if (prepared.kind !== "prepared") assert.fail();
    const before = await readFile(access.identity.databasePath);
    runner = installedWorker(x, { beforeWorkspace() { if (phase === "pre-dispatch") access!.close(); },
      afterRun() { if (phase === "before-return") x.f.setSession("replacement"); } });
    if (phase === "closed") access.close();
    if (phase === "source-header") changed = true;
    if (phase === "route") x.f.api.runtime.modelConfig.resolveDefaultModelForAgent = () => ({ provider: "synthetic", model: "changed" });
    const result = await runner.worker.runInstalledObserver(prepared.prepared);
    assert.equal(result.status, "error", JSON.stringify(result));
    assert.equal(runner.calls.length, phase === "before-return" ? 1 : 0);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await runner?.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("installed exclusions-only preparation does not issue model authority or advance progress", async () => {
  const x = await fixture(true, 2); let access: SessionAccess | undefined;
  try {
    const a = await x.attach(x.store, { ...executionLoaders, loadInstalledObserverCandidate: async () => assert.fail("no candidate for exclusions") }); access = a.access;
    await access.intakeHistory!(a.scope);
    const before = await readFile(access.identity.databasePath);
    assert.deepEqual(await access.prepareInstalledObserverExecution!(a.scope), { kind: "no_model", reason: "exclusions_only" });
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("installed fragment disclosure binds only its rendered source, not its hydrated parent; closure joins the issued synthetic host", async () => {
  const x = await fixture(true, 2, true, true); let access: SessionAccess | undefined;
  let runner: ReturnType<typeof installedWorker> | undefined;
  try {
    x.events[1].message.content = "fragment-only synthetic retained text ".repeat(4000);
    await seedExecutionPrior(x);
    x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    let hydrated = 0;
    const a = await x.attach({ ...x.store, async readHistoricalEntriesBound(r) { hydrated++; return x.store.readHistoricalEntriesBound(r); } }, executionLoaders); access = a.access;
    const prepared = await access.prepareInstalledObserverExecution!(a.scope); if (prepared.kind !== "prepared") assert.fail();
    const ticket = prepared.prepared;
    assert.equal(hydrated, 1);
    const raw = ok(await x.store.readBackfillImport({ databasePath: access.identity.databasePath, scope: a.scope,
      expected: ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: a.scope })) })); assert.ok(raw);
    const parent = ok(await x.store.readHistoricalSourceHeaders({ databasePath: access.identity.databasePath, scope: raw.storage.descriptor.scope,
      descriptor: raw.storage.descriptor, startOrdinal: "1", limit: 1, maxBytes: ownerBytes })).headers[0];
    const before = await readFile(access.identity.databasePath), entered = gate(), release = gate();
    runner = installedWorker(x);
    const cleanDraft = await runner.worker.runInstalledObserver(ticket);
    assert.equal(cleanDraft.status, "finished", JSON.stringify(cleanDraft));
    const sent = JSON.parse(runner.calls[0].prompt).sourceFields.sources;
    assert.equal(sent.length, 1); assert.notEqual(sent[0].sourceId, parent.source.entryId);
    assert.equal(runner.calls[0].prompt.includes(x.events[1].message.content), false);
    assert.equal(hydrated, 1, "clean renewals are metadata only");
    assert.deepEqual(await readFile(access.identity.databasePath), before);
    await runner.worker.dispose();
    const again = await access.prepareInstalledObserverExecution!(a.scope); if (again.kind !== "prepared") assert.fail();
    runner = installedWorker(x, { async afterRun() { entered.release(); await release.promise; } });
    const pending = runner.worker.runInstalledObserver(again.prepared);
    await entered.promise;
    let settled = false;
    const disposing = access.dispose().then(() => { settled = true; });
    await Promise.resolve(); assert.equal(settled, false);
    assert.equal(runner.calls[0].abortSignal.aborted, true);
    assert.equal(runner.worker.toolFactory(runner.calls[0]), null);
    release.release(); assert.equal((await pending).status, "error"); await disposing;
    assert.equal(hydrated, 2, "one body read per preparation, none during renewal");
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await runner?.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("installed native settlement closes tool admission before a deferred post-host renewal without aborting the clean draft", async () => {
  const x = await fixture(true, 2, true, true), entered = gate(), release = gate();
  let access: SessionAccess | undefined, runner: ReturnType<typeof installedWorker> | undefined;
  let pending: ReturnType<ReturnType<typeof installedWorker>["worker"]["runInstalledObserver"]> | undefined;
  try {
    await seedExecutionPrior(x);
    x.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    let hostSettled = false, deferred = false;
    const a = await x.attach({ ...x.store, async readBackfillImport(r) {
      if (hostSettled && !deferred) { deferred = true; entered.release(); await release.promise; }
      return x.store.readBackfillImport(r);
    } }, executionLoaders); access = a.access;
    const prepared = await access.prepareInstalledObserverExecution!(a.scope); if (prepared.kind !== "prepared") assert.fail();
    const before = await readFile(access.identity.databasePath);
    runner = installedWorker(x, { afterRun() { hostSettled = true; } });
    pending = runner.worker.runInstalledObserver(prepared.prepared);
    let returned = false; void pending.then(() => { returned = true; });
    await entered.promise;
    assert.equal(returned, false);
    const p = runner.calls[0], tools = runner.retained[0];
    assert.equal(p.abortSignal.aborted, false, "closing successful admission must not abort completion");
    assert.equal(runner.worker.toolFactory(p), null);
    assert.throws(() => tools[0].prepareArguments({ ids: [] }), /om_worker_closed/);
    await assert.rejects(tools[0].execute("after-terminal", { ids: [] }), /om_worker_closed/);
    await Promise.resolve();
    assert.equal(returned, false); assert.equal(runner.worker.toolFactory(p), null);
    release.release();
    const result = await pending;
    assert.equal(result.status, "finished", JSON.stringify(result)); if (result.status !== "finished") assert.fail();
    assert.equal(result.result.status, "draft");
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally {
    release.release(); await pending; await runner?.worker.dispose(); await access?.dispose(); await x.f.clean();
  }
});

for (const mode of ["mixed", "empty", "exclusions"] as const) test(`installed publication ${mode}: durable exact unit and records on reopen`, async () => {
  const x = await fixture(true, 3, true, true); let access: SessionAccess | undefined;
  const runner = installedWorker(x, { empty: mode === "empty" });
  let hydrated = 0, commits = 0;
  const runtime: RuntimeStore = { ...x.store,
    async readHistoricalEntriesBound(r) { hydrated++; return x.store.readHistoricalEntriesBound(r); },
    async commitInstalledHistoricalObserver(r) { commits++; return x.store.commitInstalledHistoricalObserver(r); } };
  try {
    if (mode !== "exclusions") for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    if (mode === "mixed") { Object.assign(x.events[0], { type: "compaction", summary: "synthetic generated", firstKeptEntryId: "old-0", tokensBefore: 12 }); delete (x.events[0] as { message?: unknown }).message; }
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = a.access;
    await access.intakeHistory!(a.scope);
    const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: a.scope }));
    const association = ok(await x.store.readBackfillImport({ databasePath: access.identity.databasePath, scope: a.scope, expected })); assert.ok(association);
    const descriptor = association.storage.descriptor;
    const outcome = await access.publishInstalledObserver!(a.scope);
    assert.equal(outcome.status, mode === "mixed" ? "saved" : mode === "empty" ? "clean_empty" : "exclusions_only", JSON.stringify(outcome));
    if (!("progress" in outcome)) assert.fail();
    assert.equal(commits, 1); assert.equal(hydrated, 1); assert.equal(runner.calls.length, mode === "exclusions" ? 0 : 1);
    assert.deepEqual(outcome.progress.cursor, { stage: "observer", nextOrdinal: "3", fragment: null });
    assert.equal(outcome.progress.stageRevision, "1");
    assert.equal(outcome.records, mode === "mixed" ? 1 : 0);
    const databasePath = access.identity.databasePath;
    await access.dispose();
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const described = { databasePath, scope: descriptor.scope, descriptor };
    const progress = ok(await reopened.readInstalledHistoricalObserverProgress({ ...described, expected }));
    assert.deepEqual(progress.lastResult, outcome.progress);
    const dispositions = ok(await reopened.readInstalledHistoricalDispositions({ ...described, expected, startOrdinal: "0", limit: 16 }));
    assert.deepEqual(dispositions.map(d => d.disposition.kind), mode === "mixed" ? ["excluded", "examined", "examined"] : Array(3).fill(mode === "empty" ? "examined" : "excluded"));
    const snapshot = ok(await reopened.readOwnerActiveMemorySnapshot({ databasePath, scope: a.scope, owner: expected.owner, window: expected.activeWindow, upperRevision: null }));
    assert.deepEqual(snapshot.active.map(v => v.header.id), outcome.progress.recordIds);
    if (mode === "mixed") {
      const header = snapshot.active[0].header;
      assert.equal(header.lineage[0].kind, "terminal");
      const bound = ok(await reopened.readOwnerRecordBound({ databasePath, scope: a.scope, header, upperRevision: snapshot.cut, maxBytes: ownerBytes })); assert.ok(bound);
      assert.equal(bound.record.id, outcome.progress.recordIds[0]); assert.equal(bound.record.text, "Synthetic unadmitted extraction");
      assert.equal(bound.record.metadata.policyRevision === null, false);
      assert.deepEqual(bound.record.metadata.proposedClassification, { kind: "not_configured" });
      assert.deepEqual(bound.record.metadata.admittedClassification, { kind: "not_configured" });
      assert.equal(bound.record.derivation.kind, "observation");
      if (bound.record.derivation.kind !== "observation") assert.fail();
      const sourceId = JSON.parse(runner.calls[0].prompt).sourceFields.sources[0].sourceId;
      assert.deepEqual(bound.record.derivation.sources.map(s => s.entryId), [sourceId]);
    }
    const next = await x.attach(reopened, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = next.access;
    const before = await readFile(databasePath);
    assert.deepEqual(await access.prepareHistoricalObserver!(next.scope), { kind: "end" });
    const accepted = await access.prepareInstalledAcceptedDelivery!(next.scope);
    assert.equal(accepted.status, mode === "mixed" ? "pending_reflector" : "ready", "history completion must not hide pending accepted work");
    if (mode === "mixed") assert.deepEqual(await access.publishInstalledObserver!(next.scope), { status: "no_work", reason: "pending_reflector" });
    assert.equal(commits, 1); assert.deepEqual(await readFile(databasePath), before);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("installed publication resumes fragments separately from final whole-event completion", async () => {
  const x = await fixture(true, 1, true, true); let access: SessionAccess | undefined;
  const runner = installedWorker(x);
  try {
    delete (x.events[0] as { timestamp?: number }).timestamp;
    x.events[0].message.content = "synthetic fragment payload ".repeat(4000);
    let hydrated = 0, calls = 0;
    const runtime: RuntimeStore = { ...x.store, async readHistoricalEntriesBound(r) { hydrated++; return x.store.readHistoricalEntriesBound(r); },
      async commitInstalledHistoricalObserverFragment(r) { calls++; return x.store.commitInstalledHistoricalObserverFragment(r); } };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = a.access;
    await access.intakeHistory!(a.scope);
    const first = await access.publishInstalledObserver!(a.scope); assert.equal(first.status, "saved", JSON.stringify(first)); if (!("progress" in first) || first.source !== "historical") assert.fail();
    assert.equal(first.progress.cursor.stage, "observer"); if (first.progress.cursor.stage !== "observer") assert.fail();
    assert.equal(first.progress.cursor.nextOrdinal, "0"); assert.equal(first.progress.cursor.fragment?.nextFragment, "1");
    const databasePath = access.identity.databasePath;
    await access.dispose();
    const next = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = next.access;
    const resumed = await access.prepareHistoricalObserver!(next.scope); assert.equal(resumed.kind, "fragment"); if (resumed.kind !== "fragment") assert.fail();
    assert.equal(resumed.input.fragmentIndex, "1");
    const count = resumed.input.plan.fragments.length;
    for (let i = 1; i < count; i++) {
      const result = await access.publishInstalledObserver!(next.scope); assert.equal(result.status, "saved", JSON.stringify(result)); if (!("progress" in result)) assert.fail();
      assert.deepEqual(result.progress.cursor, i + 1 === count ? { stage: "observer", nextOrdinal: "1", fragment: null }
        : { stage: "observer", nextOrdinal: "0", fragment: { manifestDigest: resumed.input.plan.manifestDigest, nextFragment: String(i + 1) } });
    }
    assert.equal(calls, count); assert.equal(hydrated, count + 1, "one body hydration per unit, plus explicit read-only resume witness");
    assert.equal(runner.calls.length, count);
    assert.deepEqual(await access.prepareHistoricalObserver!(next.scope), { kind: "end" });
    assert.deepEqual(await access.publishInstalledObserver!(next.scope), { status: "no_work", reason: "pending_reflector" });
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const expected = ok(await reopened.readMemoryOwnerBinding({ databasePath, scope: next.scope }));
    const progress = ok(await reopened.readInstalledHistoricalObserverProgress({ databasePath, scope: resumed.input.descriptor.scope, descriptor: resumed.input.descriptor, expected }));
    assert.equal(progress.revision, String(count)); assert.deepEqual(progress.cursor, { stage: "observer", nextOrdinal: "1", fragment: null });
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const mode of ["before", "frontier", "lost", "malformed", "stale", "dispose"] as const) test(`installed publication ${mode}: no pre-issue advancement or post-issue replay`, async () => {
  const x = await fixture(true, 2, true, true), entered = gate(), release = gate();
  const beforeIssue = mode === "before" || mode === "frontier";
  let access: SessionAccess | undefined, calls = 0, draftReturned = false;
  const runner = installedWorker(x, { afterRun() { if (mode === "before") x.f.setSession("replacement"); } });
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const runtime: RuntimeStore = { ...x.store, async readHistoricalSourceHeaders(r) {
      const reply = await x.store.readHistoricalSourceHeaders(r);
      return mode === "frontier" && draftReturned && reply.status === "ok" ? { ...reply, result: { ...reply.result, headers: [] } } : reply;
    }, async commitInstalledHistoricalObserver(r) {
      calls++;
      const result = await x.store.commitInstalledHistoricalObserver(r);
      if (mode === "lost") throw Error("synthetic lost reply after native commit");
      if (mode === "malformed" && result.status === "ok") return { ...result, result: { ...result.result, recordIds: [] } };
      if (mode === "stale") x.f.setSession("replacement");
      if (mode === "dispose") { entered.release(); await release.promise; }
      return result;
    } };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: { async runInstalledObserver(ticket, options) {
      const result = await runner.worker.runInstalledObserver(ticket, options); draftReturned = true; return result;
    } } }); access = a.access;
    await access.intakeHistory!(a.scope);
    const databasePath = access.identity.databasePath, expected = ok(await x.store.readMemoryOwnerBinding({ databasePath, scope: a.scope }));
    const association = ok(await x.store.readBackfillImport({ databasePath, scope: a.scope, expected })); assert.ok(association);
    const before = await readFile(databasePath), pending = access.publishInstalledObserver!(a.scope);
    if (mode === "dispose") {
      await entered.promise;
      let joined = false; const disposing = access.dispose().then(() => { joined = true; });
      await Promise.resolve(); assert.equal(joined, false, "session disposal must join the issued native call");
      release.release(); assert.deepEqual(await pending, { status: "unconfirmed" }); await disposing;
    } else assert.deepEqual(await pending, { status: beforeIssue ? "refused" : "unconfirmed" });
    assert.equal(calls, beforeIssue ? 0 : 1); assert.equal(runner.calls.length, 1);
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const progress = ok(await reopened.readInstalledHistoricalObserverProgress({ databasePath, scope: association.storage.descriptor.scope, descriptor: association.storage.descriptor, expected }));
    assert.equal(progress.revision, beforeIssue ? "0" : "1");
    if (beforeIssue) assert.deepEqual(await readFile(databasePath), before);
    else assert.equal(progress.lastResult?.recordIds.length, 1);
  } finally { release.release(); await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("shared installed Observer: paused persisted history cannot be skipped by live-only configuration", async () => {
  const x = await fixture(true, 2, true, true); let access: SessionAccess | undefined;
  try {
    x.f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: false };
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const forbidden = async (): Promise<never> => assert.fail("pending history grants no body, worker or commit authority");
    const a = await x.attach({ ...x.store, prepareInstalledObserverBound: forbidden, readHistoricalEntriesBound: forbidden,
      commitInstalledObserver: forbidden, commitInstalledHistoricalObserver: forbidden }, { ...executionLoaders, config: parsed.config,
      installedObserverWorkers: { runInstalledObserver: forbidden }, loadHistoricalObserverPreparation: forbidden }); access = a.access;
    const before = await readFile(access.identity.databasePath);
    assert.deepEqual(await access.prepareInstalledObserverExecution!(a.scope), { kind: "no_model", reason: "pending_history" });
    assert.deepEqual(await access.publishInstalledObserver!(a.scope), { status: "no_work", reason: "pending_history" });
    assert.deepEqual(await readFile(access.identity.databasePath), before); assert.equal(x.state.reads, 0);
  } finally { await access?.dispose(); await x.f.clean(); }
});

for (const history of [false, true]) test(`shared installed Observer: ${history ? "historical catch-up" : "live-only"} accepted publication retains generation and owner memory`, async () => {
  const x = await fixture(history, 2, true, true); let access: SessionAccess | undefined;
  const runner = installedWorker(x);
  let bodies = 0, commits = 0, postIssueSelections = 0, issued = false;
  const candidates: InstalledObserverCandidateRequest[] = [];
  const runtime: RuntimeStore = { ...x.store,
    async selectInstalledObserver(r) { if (issued) postIssueSelections++; return x.store.selectInstalledObserver(r); },
    async prepareInstalledObserverBound(r) { bodies++; return x.store.prepareInstalledObserverBound(r); },
    async commitInstalledObserver(r) { commits++; issued = true; assert.equal(r.input.scope.nativeGeneration, "historical-generation"); return x.store.commitInstalledObserver(r); },
  };
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker,
      loadInstalledObserverCandidate: async () => ({ async prepareInstalledObserverCandidate(r) {
        candidates.push(r); const result = await orientationNative.prepareInstalledObserverCandidate(r);
        assert.equal(result.status, "candidate"); if (result.status !== "candidate") assert.fail(JSON.stringify(result));
        assert.equal(result.promptVersion, "om-observer-v5");
        assert.deepEqual(result.tools.map(t => t.name), ["validate_source_entry_ids", "record_observations"]);
        assert.equal(result.recorderRequest.references.every(v => v.kind === "source"), true);
        return result;
      } }),
    }); access = a.access;
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    let historicalId: string | undefined;
    if (history) {
      assert.deepEqual(await access.publishInstalledObserver!(a.scope), { status: "no_work", reason: "no_binding" });
      await access.intakeHistory!(a.scope);
      const saved = await access.publishInstalledObserver!(a.scope);
      assert.equal(saved.status, "saved", JSON.stringify(saved)); if (!("progress" in saved) || saved.source !== "historical") assert.fail();
      historicalId = saved.progress.recordIds[0];
      assert.deepEqual(await access.publishInstalledObserver!(a.scope), { status: "no_work", reason: "pending_reflector" });
      const page = ok(await x.store.prepareOwnerReflector({ ...scoped, expected, limit: 64, maxBytes: ownerBytes }));
      ok(await x.store.commitOwnerReflector({ ...scoped, batchId: "shared-accepted-reflector", input: page, records: [] }));
    }
    const beforeCalls = runner.calls.length, result = await access.publishInstalledObserver!(a.scope);
    assert.equal(result.status, "saved", JSON.stringify(result)); if (!("progress" in result) || result.source !== "accepted") assert.fail();
    assert.equal(commits, 1); assert.equal(bodies, 1); assert.equal(postIssueSelections, 0, "do not renew the obsolete selection after commit");
    assert.equal(runner.calls.length, beforeCalls + 1);
    const candidate = candidates.at(-1)!;
    assert.equal(Object.hasOwn(candidate, "provenance"), false, "accepted input is never historical_snapshot");
    assert.equal(candidate.scope.nativeGeneration, a.scope.nativeGeneration);
    const body = JSON.parse(runner.calls.at(-1)!.prompt);
    assert.equal(Object.hasOwn(body, "provenance"), false);
    assert.deepEqual(body.orientation.map((v: { id: string }) => v.id), historicalId ? [historicalId] : []);
    assert.deepEqual(result.progress.cursor, { stage: "observer", capturedRevision: "1" });
    assert.equal(result.progress.stageRevision, "1"); assert.equal(result.progress.scopeRevision, "2");
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    assert.deepEqual(ok(await reopened.readInstalledObserverProgress({ ...scoped, expected })).lastResult, result.progress);
    const snapshot = ok(await reopened.readOwnerActiveMemorySnapshot({ ...scoped, owner: expected.owner, window: expected.activeWindow, upperRevision: null }));
    const header = snapshot.active.find(v => v.header.id === result.progress.recordIds[0])!.header;
    assert.equal(header.lineage[0].kind, "terminal"); if (header.lineage[0].kind !== "terminal") assert.fail();
    assert.equal(header.lineage[0].reference.origin.kind, "accepted");
    assert.equal(header.lineage[0].reference.scope.nativeGeneration, "historical-generation");
    const record = ok(await reopened.readOwnerRecordBound({ ...scoped, header, upperRevision: snapshot.cut, maxBytes: ownerBytes })); assert.ok(record);
    assert.equal(record.record.derivation.kind, "observation"); if (record.record.derivation.kind !== "observation") assert.fail();
    assert.deepEqual(record.record.derivation.sources, [candidate.sources[0].source]);
    assert.equal(record.record.text, "Synthetic unadmitted extraction");
    assert.equal(record.record.metadata.policyRevision === null, false);
    assert.deepEqual(record.record.metadata.admittedClassification, { kind: "not_configured" });
    await access.dispose();
    const b = await x.attach(reopened, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = b.access;
    const before = await readFile(scoped.databasePath);
    assert.deepEqual(await access.publishInstalledObserver!(b.scope), { status: "no_work", reason: "drained" });
    assert.deepEqual(await readFile(scoped.databasePath), before); assert.equal(commits, 1);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const mode of ["benign", "empty", "closed", "selection", "lost", "malformed"] as const) test(`shared installed accepted publication ${mode}: exact renewal and single native issuance`, async () => {
  const x = await fixture(false, 2, true, true); let access: SessionAccess | undefined;
  let commits = 0, bodies = 0;
  const runner = installedWorker(x, { empty: mode === "empty" });
  try {
    const runtime: RuntimeStore = { ...x.store,
      async prepareInstalledObserverBound(r) { bodies++; return x.store.prepareInstalledObserverBound(r); },
      async commitInstalledObserver(r) {
        commits++; const result = await x.store.commitInstalledObserver(r);
        if (mode === "lost") throw Error("synthetic accepted write reply lost");
        if (mode === "malformed" && result.status === "ok") return { ...result, result: { ...result.result, recordIds: [] } };
        return result;
      },
    };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: { async runInstalledObserver(ticket, options) {
      const result = await runner.worker.runInstalledObserver(ticket, options);
      if (mode === "closed") access!.close();
      if (mode === "selection") {
        const scoped = { databasePath: access!.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
        const selected = ok(await x.store.prepareInstalledObserver({ ...scoped, expected, maxBytes: ownerBytes })); if (selected.status !== "ready") assert.fail();
        ok(await x.store.commitInstalledObserver({ ...scoped, expected, batchId: "concurrent-examination", input: selected.input, records: [] }));
      }
      if (mode === "benign") {
        const turn = x.f.turn("future"), anchor = { entryId: "future-user", rawSeq: 20, activeMessagePosition: 20, effectiveParentId: "unfilled-gap" };
        Object.assign(turn.admission, anchor, { logicalTurnId: "future" });
        Object.assign(turn.terminal, { entryId: "future-end", rawSeq: 21, activeMessagePosition: 21, effectiveParentId: "future-user" });
        const captured = ownTurn(turn);
        ok(await x.store.capture({ databasePath: access!.identity.databasePath, scope: a.scope, target: descriptor(captured, a.scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: captured.messagesJson }));
      }
      return result;
    } } }); access = a.access;
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    const before = await readFile(scoped.databasePath), result = await access.publishInstalledObserver!(a.scope);
    const refused = mode === "closed" || mode === "selection", uncertain = mode === "lost" || mode === "malformed";
    assert.equal(result.status, refused ? "refused" : uncertain ? "unconfirmed" : mode === "empty" ? "clean_empty" : "saved", JSON.stringify(result));
    assert.equal(commits, refused ? 0 : 1); assert.equal(bodies, 1); assert.equal(runner.calls.length, 1);
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const progress = ok(await reopened.readInstalledObserverProgress({ ...scoped, expected }));
    assert.equal(progress.revision, mode === "closed" ? "0" : "1");
    if (mode === "closed") assert.deepEqual(await readFile(scoped.databasePath), before);
    else assert.equal(progress.lastResult!.recordIds.length, mode === "empty" || mode === "selection" ? 0 : 1);
    await access.dispose();
    const b = await x.attach(reopened, { ...executionLoaders, installedObserverWorkers: runner.worker }); access = b.access;
    if (mode === "closed") assert.equal((await access.prepareInstalledAcceptedDelivery!(b.scope)).status, "ready", "refusal leaves the turn eligible");
    else if (mode === "benign") assert.equal((await access.prepareInstalledAcceptedDelivery!(b.scope)).status, "ready", "later saved input remains eligible across a native gap");
    else assert.deepEqual(await access.publishInstalledObserver!(b.scope), { status: "no_work", reason: "drained" });
    assert.equal(commits, refused ? 0 : 1); assert.equal(runner.calls.length, 1, "uncertain writes are never automatically repeated");
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("protected accepted delivery: both startup modes authorize only the selected container without progress or worker effects", async () => {
  for (const history of [false, true]) {
    const x = await fixture(history, 2, true); let access: SessionAccess | undefined;
    try {
      const a = await x.attach(); access = a.access;
      if (history) {
        assert.deepEqual(await access.prepareInstalledAcceptedDelivery!(a.scope), { status: "pending_history" });
        for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
        await access.intakeHistory!(a.scope);
        const unit = await access.prepareHistoricalObserver!(a.scope); if (unit.kind !== "whole") assert.fail();
        const expected = ok(await x.store.readMemoryOwnerBinding({ databasePath: access.identity.databasePath, scope: a.scope }));
        ok(await x.store.commitInstalledHistoricalObserver({ databasePath: access.identity.databasePath, scope: unit.input.descriptor.scope, expected, batchId: "accepted-source-history", input: unit.input, dispositions: unit.dispositions,
          records: [priorRecord("accepted-source-history", "synthetic history", { kind: "observation", sources: [unit.input.entries[0].source] })] }));
        assert.deepEqual(await access.prepareInstalledAcceptedDelivery!(a.scope), { status: "pending_reflector" });
        const page = ok(await x.store.prepareOwnerReflector({ databasePath: access.identity.databasePath, scope: a.scope, expected, limit: 64, maxBytes: ownerBytes }));
        ok(await x.store.commitOwnerReflector({ databasePath: access.identity.databasePath, scope: a.scope, batchId: "accepted-source-reflect", input: page, records: [] }));
      }
      const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
      const selected = ok(await x.store.selectInstalledObserver({ ...scoped, expected })); if (selected.status !== "ready") assert.fail();
      const plain = ok(await x.store.prepareInstalledObserverBound({ ...scoped, binding: selected.binding, maxBytes: 8 * 1024 * 1024 }));
      await access.dispose(); let selections = 0, bodies = 0;
      const forbidden = async (): Promise<never> => assert.fail("no other source/model/publication operation");
      const b = await x.attach({ ...x.store, read: forbidden, prepareInstalledObserver: forbidden, readHistoricalEntriesBound: forbidden, acquire: forbidden,
        commitInstalledObserver: forbidden, commitInstalledHistoricalObserver: forbidden, commitOwnerReflector: forbidden,
        async selectInstalledObserver(r) { selections++; return x.store.selectInstalledObserver(r); },
        async prepareInstalledObserverBound(r) { bodies++; assert.equal(selections, 2); assert.deepEqual(r.binding, selected.binding); assert.equal(r.maxBytes, 8 * 1024 * 1024); return x.store.prepareInstalledObserverBound(r); },
      }, { loadHistoryIntakeModule: forbidden, installedObserverWorkers: { runInstalledObserver: forbidden } }); access = b.access;
      const before = await readFile(scoped.databasePath), supplied = { ...b.scope }, pending = access.prepareInstalledAcceptedDelivery!(supplied);
      supplied.lineageId = "late-caller-change";
      assert.deepEqual(await pending, { status: "ready", input: plain }); assert.equal(bodies, 1); assert.equal(selections, 3, "renew exact selection before and after the single hydration");
      assert.deepEqual(await readFile(scoped.databasePath), before);
      assert.throws(() => access!.prepareInstalledAcceptedDelivery!({ ...b.scope, lineageId: "foreign" }));
      assert.equal(x.state.reads, history ? 1 : 0);
      await access.dispose();
      ok(await x.store.commitInstalledObserver({ ...scoped, expected, batchId: "accepted-source-synthetic-examination", input: plain, records: [] }));
      const c = await x.attach({ ...x.store, prepareInstalledObserverBound: forbidden }); access = c.access;
      assert.deepEqual(await access.prepareInstalledAcceptedDelivery!(c.scope), { status: "drained" });
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("protected accepted delivery: unready, unavailable, malformed and foreground access never hydrate", async () => {
  for (const mode of ["pending_history", "pending_reflector", "unsupported_pending_delivery", "drained", "owner", "old_window", "required", "old_binary", "absent_activation", "actor", "projection"] as const) {
    const x = await fixture(false, 2, mode !== "absent_activation"); let access: SessionAccess | undefined;
    try {
      let bodies = 0;
      if (mode === "required") {
        await assert.rejects(x.attach({ ...x.store, async prepareInstalledObserverBound() { bodies++; assert.fail("policy denied"); } }, { policy: { mode: "required" } }));
        assert.equal(bodies, 0); continue;
      }
      const b = await x.attach({ ...x.store,
        async readMemoryOwnerBinding(r) { const reply = await x.store.readMemoryOwnerBinding(r); return mode === "old_window" && reply.status === "ok" ? { ...reply, result: { ...reply.result, activeWindow: "2" } } : reply; },
        async selectInstalledObserver(r) {
          if (mode === "old_binary") return { wireVersion: 3, status: "error", code: "INVALID_REQUEST" };
          if (["pending_history", "pending_reflector", "unsupported_pending_delivery", "drained"].includes(mode)) return { wireVersion: 3, status: "ok", scope: r.scope, result: { status: mode } } as any;
          const reply = await x.store.selectInstalledObserver(r);
          if (mode === "owner" && reply.status === "ok" && reply.result.status === "ready") return { ...reply, result: { ...reply.result, binding: { ...reply.result.binding, owner: { ...reply.result.binding.owner, activeWindow: "2" } } } };
          return reply;
        },
        async prepareInstalledObserverBound() { bodies++; assert.fail("refused/unready scope cannot hydrate"); },
      }, { ...(mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}) }); access = b.access;
      if (mode === "actor" || mode === "projection") assert.equal(access.prepareInstalledAcceptedDelivery, undefined);
      else if (mode === "owner" || mode === "old_window" || mode === "old_binary" || mode === "absent_activation") await assert.rejects(access.prepareInstalledAcceptedDelivery!(b.scope));
      else assert.deepEqual(await access.prepareInstalledAcceptedDelivery!(b.scope), { status: mode });
      assert.equal(bodies, 0); assert.equal(x.state.reads, 0);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("protected accepted delivery: late closure joins issued reads and stale authority or body replies are withheld", async () => {
  for (const phase of ["select_close", "body_close", "session", "config", "reset", "body_target"] as const) {
    const x = await fixture(false, 2, true), entered = gate(), release = gate(); let access: SessionAccess | undefined;
    try {
      let bodies = 0;
      const a = await x.attach({ ...x.store,
        async selectInstalledObserver(r) {
          const reply = await x.store.selectInstalledObserver(r);
          if (phase === "select_close") { entered.release(); await release.promise; }
          if (phase === "session") x.f.setSession("replacement");
          if (phase === "config") x.f.cfg.plugins.entries["observational-memory"].config.observer = { batchMaxTokens: 1 };
          if (phase === "reset") assert.equal((await x.store.resetLocator({ databasePath: r.databasePath, locator: access!.locator })).status, "ok");
          return reply;
        },
        async prepareInstalledObserverBound(r) {
          bodies++; const reply = await x.store.prepareInstalledObserverBound(r);
          if (phase === "body_close") { entered.release(); await release.promise; }
          if (phase === "body_target" && reply.status === "ok") return { ...reply, result: { ...reply.result, target: { ...reply.result.target, terminal: { ...reply.result.target.terminal, idempotencyKey: "substituted" } } } };
          return reply;
        },
      }); access = a.access;
      const pending = access.prepareInstalledAcceptedDelivery!(a.scope), rejected = assert.rejects(pending);
      if (phase === "select_close" || phase === "body_close") {
        await entered.promise; let settled = false;
        const disposed = access.dispose().then(() => { settled = true; }); await Promise.resolve(); assert.equal(settled, false);
        release.release(); await rejected; await disposed; assert.equal(settled, true);
      } else await rejected;
      assert.equal(bodies, phase === "body_close" || phase === "body_target" ? 1 : 0);
    } finally { release.release(); await access?.dispose(); await x.f.clean(); }
  }
});

test("common Reflector: one background method reads frozen historical and live originals without progress or source reads", async () => {
  for (const history of [false, true]) {
    const x = await fixture(history, 2, true); let access: SessionAccess | undefined;
    try {
      const a = await x.attach(x.store, { loadOwnerMemorySelection: async () => orientationNative }); access = a.access;
      const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
      const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
      const emptyBefore = await readFile(scoped.databasePath), empty = await access.prepareOwnerReflector!(a.scope);
      assert.equal(empty.status, "empty"); assert.equal(empty.page.frontier.kind, "end_of_cut");
      assert.deepEqual(empty.bodies, []); assert.deepEqual(await readFile(scoped.databasePath), emptyBefore);
      const texts = [" first whole\n", "second whole"];
      if (history) {
        for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
        await access.intakeHistory!(a.scope);
        const unit = await access.prepareHistoricalObserver!(a.scope); assert.equal(unit.kind, "whole"); if (unit.kind !== "whole") assert.fail();
        ok(await x.store.commitInstalledHistoricalObserver({ ...owned, scope: unit.input.descriptor.scope, batchId: "reflector-reader-history",
          input: unit.input, dispositions: unit.dispositions,
          records: texts.map((text, i) => priorRecord(`reader-${i}`, text, { kind: "observation", sources: [unit.input.entries[0].source] })) }));
      } else {
        const prep = ok(await x.store.prepareInstalledObserver({ ...owned, maxBytes: ownerBytes })); assert.equal(prep.status, "ready"); if (prep.status !== "ready") assert.fail();
        ok(await x.store.commitInstalledObserver({ ...owned, batchId: "reflector-reader-live", input: prep.input,
          records: texts.map((text, i) => priorRecord(`reader-${i}`, text, { kind: "observation", sources: [prep.input.messages[0].binding.source] })) }));
      }
      await access.dispose();
      let pages = 0, bodies = 0;
      const noSource = async (): Promise<never> => assert.fail("Reflector must not hydrate sources or parent memory");
      const b = await x.attach({ ...x.store, read: noSource, readSourceBound: noSource, readHistoricalEntriesBound: noSource,
        readSealedHistoricalEntries: noSource, readRecordBound: noSource, readOwnerActiveMemorySnapshot: noSource,
        async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); },
        async readOwnerRecordBound(r) { bodies++; assert.equal(r.header.kind, "observation"); return x.store.readOwnerRecordBound(r); },
      }, { loadOwnerMemorySelection: async () => orientationNative, loadHistoryIntakeModule: noSource }); access = b.access;
      const progress = ok(await x.store.readOwnerReflectorProgress(owned)), before = await readFile(scoped.databasePath);
      const result = await access.prepareOwnerReflector!(b.scope);
      assert.equal(result.status, "ready"); assert.equal(pages, 1); assert.equal(bodies, 2);
      assert.deepEqual(result.bodies.map(v => v.record.text), texts);
      assert.deepEqual(result.bodies.map(v => v.header), result.page.headers);
      assert.equal(result.page.sourceCut !== null, history); assert.equal(result.page.expectedRevision, "0"); assert.equal(result.page.after, null);
      assert.equal(result.page.headers[0].lineage[0].kind, "terminal");
      const edge = result.page.headers[0].lineage[0]; if (edge.kind !== "terminal") assert.fail();
      assert.equal(edge.reference.origin.kind, history ? "historical_event" : "accepted");
      assert.ok(Object.isFrozen(result) && Object.isFrozen(result.bodies) && Object.isFrozen(result.page));
      assert.deepEqual(ok(await x.store.readOwnerReflectorProgress(owned)), progress);
      assert.deepEqual(await readFile(scoped.databasePath), before);
      assert.throws(() => access!.prepareOwnerReflector!({ ...b.scope, lineageId: "foreign" }));
      assert.equal(x.state.reads, history ? 1 : 0);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("common Reflector: service gate and exact body classification denial issue no body reads", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x, false, true); let bodies = 0;
    const runtime: RuntimeStore = { ...x.store, async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); } };
    const before = await readFile(owned.databasePath);
    for (const mode of ["absent", "actor", "projection", "service"] as const) {
      const a = await x.attach(runtime, { ...(mode === "absent" ? {} : { loadOwnerMemorySelection: async () => orientationNative }),
        ...(mode === "actor" ? { assertActorInvocationCurrent() {} } : mode === "projection" ? { assertProjectionInvocationCurrent() {} } : {}) }); access = a.access;
      if (mode === "service") await assert.rejects(access.prepareOwnerReflector!(a.scope));
      else assert.equal(access.prepareOwnerReflector, undefined);
      await access.dispose();
    }
    assert.equal(bodies, 0); assert.deepEqual(await readFile(owned.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("common Reflector: stale lifecycle, progress, page and body withhold the bundle; disposal joins issued reads", async () => {
  for (const phase of ["close", "session", "reset", "config", "advance", "progress", "page", "body", "missing"] as const) {
    const x = await fixture(false, 2, true), entered = gate(), release = gate(); let access: SessionAccess | undefined;
    try {
      const owned = await ownerSeed(x, false, false, ["first", "second"]); let bodies = 0, pageRead = false;
      const a = await x.attach({ ...x.store,
        async prepareOwnerReflector(r) {
          const reply = await x.store.prepareOwnerReflector(r); pageRead = true;
          return phase === "page" && reply.status === "ok" ? { ...reply, result: { ...reply.result, expectedRevision: "1" } } : reply;
        },
        async readOwnerReflectorProgress(r) {
          const reply = await x.store.readOwnerReflectorProgress(r);
          return phase === "progress" && pageRead && reply.status === "ok" ? { ...reply, result: { ...reply.result, revision: "1" } } : reply;
        },
        async readOwnerRecordBound(r) {
          bodies++; const reply = await x.store.readOwnerRecordBound(r);
          if (phase === "advance") {
            const page = ok(await x.store.prepareOwnerReflector({ databasePath: owned.databasePath, scope: a.scope,
              expected: owned.expected, limit: 64, maxBytes: ownerBytes }));
            ok(await x.store.commitOwnerReflector({ databasePath: owned.databasePath, scope: a.scope,
              batchId: "reader-concurrent-progress", input: page, records: [] }));
          }
          if (phase === "body" && reply.status === "ok" && reply.result) return { ...reply, result: { ...reply.result, record: { ...reply.result.record, text: "corrupt" } } };
          if (phase === "missing" && reply.status === "ok") return { ...reply, result: null };
          if (["close", "session", "reset", "config"].includes(phase)) { entered.release(); await release.promise; }
          return reply;
        },
      }, { loadOwnerMemorySelection: async () => orientationNative }); access = a.access;
      const before = await readFile(owned.databasePath), pending = access.prepareOwnerReflector!(a.scope), rejected = assert.rejects(pending);
      if (["close", "session", "reset", "config"].includes(phase)) {
        await entered.promise;
        let disposing: Promise<void> | undefined, joined = false;
        if (phase === "close") { disposing = access.dispose().then(() => { joined = true; }); await Promise.resolve(); assert.equal(joined, false); }
        if (phase === "session") x.f.setSession("replacement");
        if (phase === "reset") assert.equal((await x.store.resetLocator({ databasePath: owned.databasePath, locator: access.locator })).status, "ok");
        if (phase === "config") x.f.cfg.plugins.entries["observational-memory"].config.observer = { batchMaxTokens: 1 };
        release.release(); await disposing;
      }
      await rejected; assert.equal(bodies, phase === "page" || phase === "progress" ? 0 : 1);
      if (phase !== "reset" && phase !== "advance") assert.deepEqual(await readFile(owned.databasePath), before);
      if (phase === "advance") assert.equal(ok(await x.store.readOwnerReflectorProgress({ databasePath: owned.databasePath,
        scope: a.scope, expected: owned.expected })).revision, "1");
    } finally { release.release(); await access?.dispose(); await x.f.clean(); }
  }
});

test("common Reflector: unfinished fragments block, while a preceding frozen prefix survives unrelated graph growth", async () => {
  const x = await fixture(true, 2); let access: SessionAccess | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    x.events[1].message.content = "雪".repeat(50000);
    const a = await x.attach(x.store, { loadOwnerMemorySelection: async () => orientationNative }); access = a.access;
    await access.intakeHistory!(a.scope);
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const whole = await access.prepareHistoricalObserver!(a.scope); assert.equal(whole.kind, "whole"); if (whole.kind !== "whole") assert.fail();
    ok(await x.store.commitInstalledHistoricalObserver({ ...owned, scope: whole.input.descriptor.scope, batchId: "reader-prefix", input: whole.input,
      dispositions: whole.dispositions, records: [priorRecord("eligible-prefix", "complete original", { kind: "observation", sources: [whole.input.entries[0].source] })] }));
    const fragment = await access.prepareHistoricalObserver!(a.scope); assert.equal(fragment.kind, "fragment"); if (fragment.kind !== "fragment") assert.fail();
    ok(await x.store.commitInstalledHistoricalObserverFragment({ ...owned, scope: fragment.input.descriptor.scope, batchId: "reader-partial", input: fragment.input,
      records: [priorRecord("unfinished-original", "must not read", { kind: "observation", sources: [fragment.sources[0].source] })] }));
    const next = await access.prepareHistoricalObserver!(a.scope); assert.equal(next.kind, "fragment"); if (next.kind !== "fragment") assert.fail();
    await access.dispose(); let pages = 0, afterArrival: Buffer | undefined;
    const b = await x.attach({ ...x.store,
      async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); },
      async readOwnerRecordBound(r) {
        assert.equal(r.header.id, "eligible-prefix");
        const body = await x.store.readOwnerRecordBound(r);
        // A separate synthetic writer adds an ineligible original after page capture.
        ok(await x.store.commitInstalledHistoricalObserverFragment({ ...owned, scope: next.input.descriptor.scope,
          batchId: "reader-later-arrival", input: next.input,
          records: [priorRecord("later-original", "not part of this cut", { kind: "observation", sources: [next.sources[0].source] })] }));
        afterArrival = await readFile(owned.databasePath);
        return body;
      },
    }, { loadOwnerMemorySelection: async () => orientationNative }); access = b.access;
    const progress = ok(await x.store.readOwnerReflectorProgress(owned)), prefix = await access.prepareOwnerReflector!(b.scope);
    assert.equal(prefix.status, "ready"); assert.equal(prefix.page.frontier.kind, "blocked");
    assert.equal(prefix.page.sourceCut?.observerRevision, "2");
    assert.deepEqual(prefix.bodies.map(v => v.record.id), ["eligible-prefix"]); assert.equal(pages, 1);
    assert.ok(afterArrival); assert.deepEqual(await readFile(owned.databasePath), afterArrival);
    assert.deepEqual(ok(await x.store.readOwnerReflectorProgress(owned)), progress);
    // Synthetic advancement only to expose the next, empty blocked frontier.
    ok(await x.store.commitOwnerReflector({ ...scoped, batchId: "reader-examine-prefix", input: prefix.page, records: [] }));
    const blockedBefore = await readFile(owned.databasePath), blocked = await access.prepareOwnerReflector!(b.scope);
    assert.equal(blocked.status, "blocked"); assert.equal(blocked.page.frontier.kind, "blocked"); assert.deepEqual(blocked.bodies, []);
    assert.deepEqual(await readFile(owned.databasePath), blockedBefore);
  } finally { await access?.dispose(); await x.f.clean(); }
});

for (const history of [true, false]) test(`installed extraction callback ${history ? "history-first" : "live-only"}: bounded passes, source order, receipts and metadata-only reopen`, async () => {
  const x = await fixture(history, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const options = { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker };
    const a = await x.attach(x.store, options); access = a.access;
    assert.equal(await extractionPass(access, a.scope), "yield");
    assert.equal(runner.calls.length, 2, "one Observer and one Reflector inference at most");
    const firstObserver = JSON.parse(runner.calls[0].prompt), firstReflector = JSON.parse(runner.calls[1].prompt);
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const firstProgress = ok(await x.store.readOwnerReflectorProgress(owned));
    assert.equal(firstProgress.revision, "1"); assert.ok(firstProgress.lastResult);
    const firstReflection = firstProgress.lastResult.recordIds[0], firstId = firstReflector.observations[0].id;
    assert.deepEqual(firstReflector.orientation, [], "citable overlap is not duplicated as orientation");
    if (history) {
      assert.match(runner.calls[0].prompt, /invented old 0/);
      assert.doesNotMatch(runner.calls[0].prompt, /invented complete accepted answer/);
      assert.equal(x.state.reads, 1);
    } else {
      assert.match(runner.calls[0].prompt, /invented complete accepted answer/);
      assert.equal(x.state.reads, 0); assert.equal(x.state.loads, 0);
    }
    assert.deepEqual(firstObserver.orientation, []);
    await access.dispose();
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const b = await x.attach(reopened, { ...options, loadHistoryIntakeModule: async () => assert.fail("sealed/live-only passes must not reload native history") }); access = b.access;
    if (!history) {
      // A new contiguous accepted source wakes the same installed-live route.
      const turn = x.f.turn("successor");
      delete (turn.messages[0] as { opaque?: unknown }).opaque;
      Object.assign(turn.messages[1], { content: [{ type: "text", text: "invented complete accepted answer successor" }] });
      Object.assign(turn.admission, { entryId: "successor-user", rawSeq: 4, activeMessagePosition: 4, effectiveParentId: "terminal", logicalTurnId: "successor" });
      Object.assign(turn.terminal, { entryId: "successor-end", rawSeq: 5, activeMessagePosition: 5, effectiveParentId: "successor-user" });
      const captured = ownTurn(turn);
      ok(await reopened.capture({ ...scoped, target: descriptor(captured, b.scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: captured.messagesJson }));
    }
    {
      assert.equal(await extractionPass(access, b.scope), "yield");
      assert.equal(runner.calls.length, 4);
      const accepted = JSON.parse(runner.calls[2].prompt), reflected = JSON.parse(runner.calls[3].prompt);
      assert.match(runner.calls[2].prompt, /invented complete accepted answer/);
      assert.deepEqual(new Set(accepted.orientation.map((v: { id: string }) => v.id)), new Set([firstId, firstReflection]));
      assert.deepEqual(new Set(reflected.orientation.map((v: { id: string }) => v.id)), new Set([firstId, firstReflection]));
      const progress = ok(await reopened.readOwnerReflectorProgress(owned));
      assert.equal(progress.revision, "2"); assert.ok(progress.lastBatchId); assert.match(progress.lastBatchDigest!, /^[a-f0-9]{64}$/);
      const snapshot = ok(await reopened.readOwnerActiveMemorySnapshot({ ...scoped, owner: expected.owner, window: expected.activeWindow, upperRevision: null }));
      const header = snapshot.active.find(v => v.header.id === progress.lastResult!.recordIds[0])!.header;
      assert.deepEqual(header.lineage.map(v => v.kind === "memory" ? v.id : null), reflected.observations.map((v: { id: string }) => v.id));
    }
    const calls = runner.calls.length, before = await readFile(scoped.databasePath);
    assert.equal(await extractionPass(access, b.scope), "caught_up");
    assert.equal(await extractionPass(access, b.scope), "caught_up");
    assert.equal(runner.calls.length, calls); assert.deepEqual(await readFile(scoped.databasePath), before);
    assert.equal(x.state.reads, history ? 1 : 0);
    const observer = ok(await reopened.readInstalledObserverProgress(owned));
    assert.equal(observer.revision, history ? "1" : "2"); assert.ok(observer.lastBatchId); assert.ok(observer.lastBatchDigest);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("installed extraction EXT-MODE-001: enabling backfill on examined live-only activation refuses before ready Reflector effects", async () => {
  const x = await fixture(false, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0;
  try {
    const options = { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker };
    const a = await x.attach(x.store, options); access = a.access;
    assert.equal((await access.publishInstalledObserver!(a.scope)).status, "saved");
    assert.equal((await access.prepareOwnerReflector!(a.scope)).status, "ready", "persist a live-only examination with an eligible reflection");
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const observer = ok(await x.store.readInstalledObserverProgress(owned)), reflector = ok(await x.store.readOwnerReflectorProgress(owned));
    assert.equal(observer.revision, "1"); assert.equal(reflector.revision, "0");
    await access.dispose();
    x.f.cfg.plugins.entries["observational-memory"].config.backfill.enabled = true;
    const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const b = await x.attach({ ...reopened,
      async prepareOwnerReflector(r) { pages++; return reopened.prepareOwnerReflector(r); },
      readBackfillImport: async () => assert.fail("no intake on unsupported transition"),
      read: async () => assert.fail("no capture body on unsupported transition"),
      prepareInstalledObserverBound: async () => assert.fail("no accepted body on unsupported transition"),
      readHistoricalEntriesBound: async () => assert.fail("no history body on unsupported transition"),
      readOwnerRecordBound: async () => assert.fail("no memory body on unsupported transition"),
    }, { ...options, config: parsed.config }); access = b.access;
    assert.deepEqual(b.scope, a.scope);
    const before = await readFile(scoped.databasePath), calls = runner.calls.length;
    await assert.rejects(access.verifyInstalledExtraction!(a.scope), /^Error: OM_INSTALLED_EXTRACTION_MODE_TRANSITION_UNSUPPORTED$/);
    assert.equal(await extractionPass(access, a.scope), "failed");
    assert.equal(pages, 0); assert.equal(runner.calls.length, calls);
    assert.equal(x.state.loads, 0); assert.equal(x.state.reads, 0);
    assert.deepEqual(ok(await reopened.readInstalledObserverProgress(owned)), observer);
    assert.deepEqual(ok(await reopened.readOwnerReflectorProgress(owned)), reflector);
    assert.equal(ok(await reopened.readBackfillBoundary(owned)), null);
    assert.deepEqual(await readFile(scoped.databasePath), before);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("installed extraction callback: reopen resumes interrupted Reflector before admitting another Observer", async () => {
  const x = await fixture(true, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const options = { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker };
    const a = await x.attach(x.store, options); access = a.access;
    await access.intakeHistory!(a.scope);
    const observed = await access.publishInstalledObserver!(a.scope); assert.equal(observed.status, "saved");
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const association = ok(await x.store.readBackfillImport(owned)); assert.ok(association);
    const historical = { ...owned, scope: association.storage.descriptor.scope, descriptor: association.storage.descriptor };
    const checkpoint = ok(await x.store.readInstalledHistoricalObserverProgress(historical));
    await access.dispose();
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const b = await x.attach(reopened, { ...options, loadHistoryIntakeModule: async () => assert.fail("sealed restart") }); access = b.access;
    assert.equal(await extractionPass(access, b.scope), "yield");
    assert.equal(runner.calls.length, 2, "prior ready Reflector page consumes this pass alone");
    assert.ok(JSON.parse(runner.calls[1].prompt).observations);
    assert.deepEqual(ok(await reopened.readInstalledHistoricalObserverProgress(historical)), checkpoint);
    assert.equal(ok(await reopened.readInstalledObserverProgress(owned)).revision, "0");
    assert.equal(await extractionPass(access, b.scope), "yield");
    assert.equal(runner.calls.length, 4);
    const orientation = JSON.parse(runner.calls[2].prompt).orientation;
    assert.equal(orientation.length, 2, "next Observer sees the resumed reflection");
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const sharedDrive of [false, true]) for (const held of ["same-entry", "sealed-overlap", "foreign-only"] as const)
test(`R1 ${sharedDrive ? "memory" : "extraction"} driver: prior committed A ${held === "foreign-only" ? "cannot borrow a foreign-only wake" : `finishes before held ${held} B`}`, async () => {
  const history = held === "sealed-overlap", x = await fixture(history, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0, maintenance = 0;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const options = { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker };
    const a = await x.attach(x.store, options); access = a.access;
    if (history) assert.equal(await extractionPass(access, a.scope), "yield", "finish sealed history before A");
    assert.equal((await access.publishInstalledObserver!(a.scope)).status, "saved");
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const observer = ok(await x.store.readInstalledObserverProgress(owned));
    const prior = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
    assert.equal(prior.headers.length, 1, "A is already durable and awaiting reflection");
    const reflector = ok(await x.store.readOwnerReflectorProgress(owned));
    const turn = x.f.turn("held-B");
    Object.assign(turn.admission, { entryId: "held-user", logicalTurnId: "held-B", rawSeq: 4, activeMessagePosition: 4 });
    Object.assign(turn.terminal, { entryId: "held-user", effectiveParentId: "unrelated", rawSeq: 5, activeMessagePosition: 5 });
    if (held === "sealed-overlap") {
      turn.admission.entryId = "old-0"; turn.terminal.entryId = "old-1";
    }
    let pendingScope = a.scope;
    if (held === "foreign-only") {
      const acquired = await x.store.acquire({ databasePath: scoped.databasePath, locator: access.locator, nativeGeneration: "foreign" });
      assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail(); pendingScope = acquired.scope;
      turn.admission.generation = "foreign"; turn.terminal.generation = "foreign";
      turn.terminal.entryId = "foreign-terminal";
    }
    const capture = ownTurn(turn);
    ok(await x.store.capture({ databasePath: scoped.databasePath, scope: pendingScope, target: descriptor(capture, pendingScope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: capture.messagesJson }));
    if (held !== "foreign-only") {
      const later = x.f.turn("later-C");
      Object.assign(later.admission, { entryId: "later-user", logicalTurnId: "later-C", rawSeq: 6, activeMessagePosition: 6 });
      Object.assign(later.terminal, { entryId: "later-terminal", effectiveParentId: "later-user", rawSeq: 7, activeMessagePosition: 7 });
      const c = ownTurn(later);
      ok(await x.store.capture({ ...scoped, target: descriptor(c, a.scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: c.messagesJson }));
    }
    await access.dispose();
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const b = await x.attach({ ...reopened,
      async prepareOwnerReflector(r) { pages++; return reopened.prepareOwnerReflector(r); },
      prepareInstalledObserverBound: async () => assert.fail("held B and later C must never hydrate"),
    }, { ...options, loadHistoryIntakeModule: async () => assert.fail("no sealed history redispatch") }); access = b.access;
    const calls = runner.calls.length;
    assert.deepEqual(ok(await reopened.selectInstalledObserver(owned)), { status: held === "foreign-only" ? "unsupported_pending_delivery" : "pending_reflector" });
    const binding = sharedDrive ? { ...access, async publishInstalledMaintenance() { maintenance++; assert.fail("held B must not authorize maintenance"); } } : access;
    const drive = sharedDrive ? createInstalledMemoryDriver() : createInstalledExtractionDriver();
    if (held === "foreign-only") {
      await assert.rejects(access.verifyInstalledExtraction!(a.scope), /^Error: OM_INSTALLED_EXTRACTION_REFUSED$/);
      assert.equal(await extractionPass(binding, a.scope, drive), "failed");
      assert.equal(pages, 0); assert.equal(runner.calls.length, calls);
      assert.deepEqual(ok(await reopened.readOwnerReflectorProgress(owned)), reflector);
    } else {
      assert.equal(await access.verifyInstalledExtraction!(a.scope), history ? "history_first" : "live_only");
      assert.equal(await extractionPass(binding, a.scope, drive), sharedDrive ? "failed" : "yield");
      assert.equal(runner.calls.length, calls + 1, "only the pending Reflector runs");
      const request = JSON.parse(runner.calls.at(-1)!.prompt);
      assert.equal(request.stage, "reflector");
      assert.deepEqual(request.observations.map((v: { id: string }) => v.id), prior.headers.map(h => h.id));
      const completed = ok(await reopened.readOwnerReflectorProgress(owned));
      assert.equal(BigInt(completed.revision), BigInt(reflector.revision) + 1n);
      assert.equal(completed.lastResult!.recordIds.length, 1);
      assert.deepEqual(ok(await reopened.selectInstalledObserver(owned)), { status: "unsupported_pending_delivery" });
      await assert.rejects(access.verifyInstalledExtraction!(a.scope), /^Error: OM_INSTALLED_EXTRACTION_REFUSED$/);
      const before = await readFile(scoped.databasePath), afterCalls = runner.calls.length;
      assert.equal(await extractionPass(binding, a.scope, drive), "failed", "held B stays refused after A completes");
      assert.equal(runner.calls.length, afterCalls); assert.deepEqual(await readFile(scoped.databasePath), before);
    }
    assert.equal(maintenance, 0);
    assert.deepEqual(ok(await reopened.readInstalledObserverProgress(owned)), observer, "B and later C get no Observer checkpoint or receipt");
    assert.equal(ok(await reopened.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 })).receipts.length, 1);
    assert.equal(ok(await reopened.read({ databasePath: scoped.databasePath, scope: pendingScope, advancementId: "held-B" })).target!.messagesJson, capture.messagesJson, "B remains saved");
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const mode of ["alternate", "null", "disabled-history", "paused", "uninstalled"] as const)
test(`installed extraction callback ${mode}: no owner-wide Reflector effects without exact enabled route`, async () => {
  const history = mode !== "uninstalled";
  const x = await fixture(history, 2, mode !== "uninstalled", true), runner = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const options = { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker };
    const a = await x.attach(x.store, options); access = a.access;
    if (history) {
      await access.intakeHistory!(a.scope);
      assert.equal((await access.publishInstalledObserver!(a.scope)).status, "saved", "leave owner-wide reflection eligible");
    }
    let scope = a.scope;
    if (mode === "alternate") {
      const acquired = await x.store.acquire({ databasePath: access.identity.databasePath, locator: access.locator, nativeGeneration: "alternate" });
      assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail(); scope = acquired.scope;
    }
    await access.dispose();
    let config = x.f.config;
    if (mode === "disabled-history") {
      x.f.cfg.plugins.entries["observational-memory"].config.backfill.enabled = false;
      const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail(); config = parsed.config;
    }
    const b = await x.attach({ ...x.store,
      async selectInstalledObserver(r) {
        const selected = await x.store.selectInstalledObserver(r);
        if (mode === "paused") x.f.cfg.plugins.entries["observational-memory"].config.enabled = false;
        return selected;
      },
      async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); },
      read: async () => assert.fail("route choice must not read capture bodies"),
      prepareInstalledObserverBound: async () => assert.fail("route choice must not read accepted bodies"),
      readHistoricalEntriesBound: async () => assert.fail("route choice must not read history bodies"),
    }, { ...options, config }); access = b.access;
    const scopes = await access.discoverScopes();
    if (mode === "null") scope = scopes.find(s => s.nativeGeneration === null)!;
    assert.ok(scope);
    const calls = runner.calls.length, before = await readFile(access.identity.databasePath);
    assert.equal(await extractionPass(access, scope), "failed");
    assert.equal(pages, 0); assert.equal(runner.calls.length, calls);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const mode of ["observer-refused", "observer-lost", "reflector-refused", "reflector-lost"] as const)
test(`installed extraction callback ${mode}: stops without self-rearm and retains independent durable receipts`, async () => {
  const x = await fixture(false, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined, observerWrites = 0, reflectorWrites = 0;
  try {
    const a = await x.attach({ ...x.store,
      async commitInstalledObserver(r) {
        observerWrites++; const result = await x.store.commitInstalledObserver(r);
        if (mode === "observer-lost") throw Error("synthetic lost Observer reply");
        return result;
      },
      async commitOwnerReflector(r) {
        reflectorWrites++; const result = await x.store.commitOwnerReflector(r);
        if (mode === "reflector-lost") throw Error("synthetic lost Reflector reply");
        return result;
      },
    }, { ...executionLoaders,
      installedObserverWorkers: { async runInstalledObserver(ticket) {
        if (mode === "observer-refused") { ticket.dispose(); return { status: "error", code: "POLICY_REFUSED" }; }
        return runner.worker.runInstalledObserver(ticket);
      } },
      installedReflectorWorkers: { async runInstalledReflector(ticket) {
        if (mode === "reflector-refused") { ticket.dispose(); return { status: "error", code: "POLICY_REFUSED" }; }
        return runner.worker.runInstalledReflector(ticket);
      } },
    }); access = a.access;
    assert.equal(await extractionPass(access, a.scope), "failed");
    assert.equal(observerWrites, mode === "observer-refused" ? 0 : 1);
    assert.equal(reflectorWrites, mode === "reflector-lost" ? 1 : 0);
    const reopened = loadNativeBinding(addonPath).runtimeStore, scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await reopened.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    assert.equal(ok(await reopened.readInstalledObserverProgress(owned)).revision, mode === "observer-refused" ? "0" : "1");
    assert.equal(ok(await reopened.readOwnerReflectorProgress(owned)).revision, mode === "reflector-lost" ? "1" : "0");
    assert.equal(runner.calls.length, mode === "observer-refused" ? 0 : mode === "reflector-lost" ? 2 : 1);
    if (mode === "reflector-lost" || mode === "observer-lost") {
      await access.dispose();
      const b = await x.attach(reopened, { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker }); access = b.access;
      if (mode === "observer-lost") assert.equal(await extractionPass(access, b.scope), "yield", "a later dispatch resumes only the eligible Reflector");
      assert.equal(await extractionPass(access, b.scope), "caught_up"); assert.equal(runner.calls.length, 2, "lost confirmed-on-disk work is not replayed after reopen");
    }
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("common installed Reflector: real shared Observer handoff, noncitable orientation, lineage and durable witnesses", async () => {
  const x = await fixture(true, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0, writes = 0;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    const runtime: RuntimeStore = { ...x.store,
      async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); },
      async commitOwnerReflector(r) { writes++; return x.store.commitOwnerReflector(r); },
    };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker }); access = a.access;
    await access.intakeHistory!(a.scope);
    const history = await access.publishInstalledObserver!(a.scope);
    assert.equal(history.status, "saved", JSON.stringify(history)); if (!("progress" in history)) assert.fail();
    const historyId = history.progress.recordIds[0], scoped = { databasePath: access.identity.databasePath, scope: a.scope };
    const expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    assert.deepEqual(await access.publishInstalledObserver!(a.scope), { status: "no_work", reason: "pending_reflector" });
    const reflected = await access.publishInstalledReflector!(a.scope);
    assert.equal(reflected.status, "saved", JSON.stringify(reflected)); if (!("progress" in reflected)) assert.fail();
    assert.equal(reflected.records, 1); assert.equal(pages, 1); assert.equal(writes, 1);
    const historyReflection = reflected.progress.recordIds[0], firstBody = JSON.parse(runner.calls[1].prompt);
    assert.deepEqual(firstBody.observations.map((v: { id: string }) => v.id), [historyId]);
    assert.deepEqual(firstBody.orientation, [], "exact overlap appears once, as citable evidence");
    const accepted = await access.publishInstalledObserver!(a.scope);
    assert.equal(accepted.status, "saved", JSON.stringify(accepted)); if (!("progress" in accepted) || accepted.source !== "accepted") assert.fail();
    const acceptedId = accepted.progress.recordIds[0];
    const next = await access.publishInstalledReflector!(a.scope);
    assert.equal(next.status, "saved", JSON.stringify(next)); if (!("progress" in next)) assert.fail();
    const body = JSON.parse(runner.calls[3].prompt);
    assert.deepEqual(body.observations.map((v: { id: string }) => v.id), [acceptedId]);
    assert.deepEqual(new Set(body.orientation.map((v: { id: string }) => v.id)), new Set([historyId, historyReflection]));
    // The fake host attempted to preflight the orientation ID. The real paired
    // recorder refused it, but accepted only the actual new original below.
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    const snapshot = ok(await reopened.readOwnerActiveMemorySnapshot({ ...scoped, owner: expected.owner, window: expected.activeWindow, upperRevision: null }));
    const header = snapshot.active.find(v => v.header.id === next.progress.recordIds[0])!.header;
    assert.deepEqual(header.lineage.map(e => e.kind === "memory" ? e.id : null), [acceptedId]);
    const record = ok(await reopened.readOwnerRecordBound({ ...scoped, header, upperRevision: snapshot.cut, maxBytes: ownerBytes })); assert.ok(record);
    assert.deepEqual(record.record.derivation, { kind: "reflection", observationIds: [acceptedId] });
    assert.deepEqual(record.record.metadata.admittedClassification, { kind: "not_configured" });
    const acceptedHeader = snapshot.active.find(v => v.header.id === acceptedId)!.header;
    const acceptedRecord = ok(await reopened.readOwnerRecordBound({ ...scoped, header: acceptedHeader, upperRevision: snapshot.cut, maxBytes: ownerBytes })); assert.ok(acceptedRecord);
    assert.deepEqual(record.record.metadata.sourceTime, acceptedRecord.record.metadata.sourceTime);
    const progress = ok(await reopened.readOwnerReflectorProgress(owned));
    assert.equal(progress.revision, "2"); assert.deepEqual(progress.lastResult, next.progress);
    assert.ok(progress.lastBatchId); assert.match(progress.lastBatchDigest!, /^[a-f0-9]{64}$/);
    assert.deepEqual(progress.after, { revision: acceptedHeader.createdRevision, ordinal: acceptedHeader.appendOrdinal });
    await access.dispose();
    const b = await x.attach(reopened, { ...executionLoaders, installedReflectorWorkers: runner.worker }); access = b.access;
    const before = await readFile(scoped.databasePath);
    assert.deepEqual(await access.publishInstalledReflector!(b.scope), { status: "no_work", reason: "empty" });
    assert.deepEqual(await readFile(scoped.databasePath), before); assert.equal(runner.calls.length, 4); assert.equal(pages, 2); assert.equal(writes, 2);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

for (const mode of ["empty", "no_submission", "pre-dispatch", "stale", "lost", "malformed", "late-close", "dispose"] as const)
test(`common installed Reflector ${mode}: exact page, retained Observer progress, bounded issue`, async () => {
  const x = await fixture(false, 2, true, true), entered = gate(), release = gate();
  let access: SessionAccess | undefined, writes = 0, abandoned = 0, draftReturned = false;
  const observer = installedWorker(x);
  const runner = installedWorker(x, { empty: mode === "empty", noSubmission: mode === "no_submission",
    beforeWorkspace() { if (mode === "pre-dispatch") access!.close(); } });
  try {
    const runtime: RuntimeStore = { ...x.store,
      async readOwnerReflectorProgress(r) {
        const reply = await x.store.readOwnerReflectorProgress(r);
        return mode === "stale" && draftReturned && reply.status === "ok" ? { ...reply, result: { ...reply.result, revision: "1" } } : reply;
      },
      async commitOwnerReflector(r) {
        writes++; const reply = await x.store.commitOwnerReflector(r);
        if (mode === "lost") throw Error("synthetic lost response after commit");
        if (mode === "malformed" && reply.status === "ok") return { ...reply, result: { ...reply.result, recordIds: [] } };
        if (mode === "late-close") access!.close();
        if (mode === "dispose") { entered.release(); await release.promise; }
        return reply;
      },
    };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: observer.worker,
      loadInstalledReflectorCandidate: async () => ({ async prepareInstalledReflectorCandidate(r) {
        const pair = await orientationNative.prepareInstalledReflectorCandidate(r);
        if (pair.status !== "candidate") return pair;
        return Object.freeze({ ...pair, recorder: { preflight: pair.recorder.preflight.bind(pair.recorder), submit: pair.recorder.submit.bind(pair.recorder),
          finish: pair.recorder.finish.bind(pair.recorder), abandon() { abandoned++; pair.recorder.abandon(); } } });
      } }),
      installedReflectorWorkers: { async runInstalledReflector(ticket) { const result = await runner.worker.runInstalledReflector(ticket); draftReturned = true; return result; } },
    }); access = a.access;
    const saved = await access.publishInstalledObserver!(a.scope); assert.equal(saved.status, "saved", JSON.stringify(saved));
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const observerProgress = ok(await x.store.readInstalledObserverProgress(owned)), before = await readFile(scoped.databasePath);
    const pending = access.publishInstalledReflector!(a.scope);
    if (mode === "dispose") {
      await entered.promise;
      let joined = false; const disposing = access.dispose().then(() => { joined = true; });
      await Promise.resolve(); assert.equal(joined, false); release.release();
      assert.deepEqual(await pending, { status: "unconfirmed" }); await disposing;
    } else {
      const result = await pending;
      assert.equal(result.status, mode === "empty" ? "clean_empty" : ["lost", "malformed", "late-close"].includes(mode) ? "unconfirmed" : "refused", JSON.stringify(result));
    }
    const issued = ["empty", "lost", "malformed", "late-close", "dispose"].includes(mode);
    assert.equal(writes, Number(issued)); assert.equal(runner.calls.length, mode === "pre-dispatch" ? 0 : 1); assert.ok(abandoned > 0);
    const reopened = loadNativeBinding(addonPath).runtimeStore;
    assert.deepEqual(ok(await reopened.readInstalledObserverProgress(owned)), observerProgress, "Observer publication is never rolled back");
    const progress = ok(await reopened.readOwnerReflectorProgress(owned)); assert.equal(progress.revision, issued ? "1" : "0");
    if (!issued) assert.deepEqual(await readFile(scoped.databasePath), before);
    else {
      assert.equal(progress.lastResult?.recordIds.length, mode === "empty" ? 0 : 1);
      if (mode === "empty") assert.equal(progress.lastResult!.graphRevision, "1", "clean-empty examines without adding graph records");
      await access.dispose();
      const b = await x.attach(reopened, { ...executionLoaders, installedReflectorWorkers: runner.worker }); access = b.access;
      assert.deepEqual(await access.publishInstalledReflector!(b.scope), { status: "no_work", reason: "empty" });
      assert.equal(writes, 1); assert.equal(runner.calls.length, 1, "unconfirmed effects are never blindly replayed");
    }
  } finally { release.release(); await observer.worker.dispose(); await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("common installed Reflector: processes one eligible prefix, never passes an unfinished fragment barrier", async () => {
  const x = await fixture(true, 2, true, true), runner = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0, writes = 0;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    x.events[1].message.content = "synthetic fragment-only text ".repeat(4000);
    const runtime: RuntimeStore = { ...x.store,
      async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); },
      async commitOwnerReflector(r) { writes++; return x.store.commitOwnerReflector(r); },
    };
    const a = await x.attach(runtime, { ...executionLoaders, installedObserverWorkers: runner.worker, installedReflectorWorkers: runner.worker }); access = a.access;
    await access.intakeHistory!(a.scope);
    const prefix = await access.publishInstalledObserver!(a.scope); assert.equal(prefix.status, "saved", JSON.stringify(prefix)); if (!("progress" in prefix)) assert.fail();
    const partial = await access.publishInstalledObserver!(a.scope); assert.equal(partial.status, "saved", JSON.stringify(partial)); if (!("progress" in partial)) assert.fail();
    assert.ok("nextOrdinal" in partial.progress.cursor && partial.progress.cursor.fragment);
    const saved = await access.publishInstalledReflector!(a.scope); assert.equal(saved.status, "saved", JSON.stringify(saved));
    assert.deepEqual(JSON.parse(runner.calls[2].prompt).observations.map((v: { id: string }) => v.id), prefix.progress.recordIds);
    const before = await readFile(access.identity.databasePath);
    assert.deepEqual(await access.publishInstalledReflector!(a.scope), { status: "no_work", reason: "blocked" });
    assert.equal(runner.calls.length, 3); assert.equal(pages, 2); assert.equal(writes, 1);
    assert.deepEqual(await readFile(access.identity.databasePath), before);
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    const association = ok(await x.store.readBackfillImport({ ...scoped, expected })); assert.ok(association);
    const progress = ok(await x.store.readInstalledHistoricalObserverProgress({ ...scoped, expected, scope: association.storage.descriptor.scope, descriptor: association.storage.descriptor }));
    assert.deepEqual(progress.lastResult, partial.progress);
    // The finite extraction callback must not mistake this barrier for drained
    // work or stop the next fragment behind an empty Reflector page.
    assert.equal(await extractionPass(access, a.scope), "yield");
    assert.equal(runner.calls.length, 5, "one final Observer fragment then one newly eligible Reflector inference");
    assert.ok(JSON.parse(runner.calls[3].prompt).sourceFields);
    assert.ok(JSON.parse(runner.calls[4].prompt).observations);
    assert.equal(writes, 2);
    const advanced = ok(await x.store.readInstalledHistoricalObserverProgress({ ...scoped, expected, scope: association.storage.descriptor.scope, descriptor: association.storage.descriptor }));
    assert.equal(BigInt(advanced.revision), BigInt(progress.revision) + 1n);
  } finally { await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

test("common installed Reflector: benign graph growth does not re-page or replace the frozen evidence cut", async () => {
  const x = await fixture(false, 2, true, true), observer = installedWorker(x);
  let access: SessionAccess | undefined, pages = 0, concurrentError: unknown;
  const runner = installedWorker(x, { async afterRun() {
    try {
    const scoped = { databasePath: access!.identity.databasePath, scope: savedScope! }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    const turn = x.f.turn("future");
    Object.assign(turn.admission, { entryId: "future-user", rawSeq: 4, activeMessagePosition: 4, effectiveParentId: "terminal", logicalTurnId: "future" });
    Object.assign(turn.terminal, { entryId: "future-end", rawSeq: 5, activeMessagePosition: 5, effectiveParentId: "future-user" });
    const captured = ownTurn(turn);
    ok(await x.store.capture({ ...scoped, target: descriptor(captured, savedScope!.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: captured.messagesJson }));
    const prepared = ok(await x.store.prepareInstalledObserver({ ...scoped, expected, maxBytes: ownerBytes }));
    assert.equal(prepared.status, "ready"); if (prepared.status !== "ready") assert.fail();
    // Synthetic concurrent writer, not a substitute for this journey's shared
    // Observer or the common Reflector under test.
    ok(await x.store.commitInstalledObserver({ ...scoped, expected, input: prepared.input, batchId: "concurrent-new-original",
      records: [priorRecord("future-original", "new unrelated original", { kind: "observation", sources: [prepared.input.messages[0].binding.source] })] }));
    } catch (error) { concurrentError = error; throw error; }
  } });
  let savedScope: Awaited<ReturnType<typeof x.attach>>["scope"] | undefined;
  try {
    const a = await x.attach({ ...x.store, async prepareOwnerReflector(r) { pages++; return x.store.prepareOwnerReflector(r); } },
      { ...executionLoaders, installedObserverWorkers: observer.worker, installedReflectorWorkers: runner.worker }); access = a.access; savedScope = a.scope;
    const observed = await access.publishInstalledObserver!(a.scope); assert.equal(observed.status, "saved", JSON.stringify(observed)); if (!("progress" in observed)) assert.fail();
    const reflected = await access.publishInstalledReflector!(a.scope); assert.ifError(concurrentError); assert.equal(reflected.status, "saved", JSON.stringify(reflected)); if (!("progress" in reflected)) assert.fail();
    assert.equal(pages, 1); assert.equal(runner.calls.length, 1);
    assert.deepEqual(JSON.parse(runner.calls[0].prompt).observations.map((v: { id: string }) => v.id), observed.progress.recordIds);
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped));
    const page = ok(await loadNativeBinding(addonPath).runtimeStore.prepareOwnerReflector({ ...scoped, expected, limit: 64, maxBytes: ownerBytes }));
    assert.deepEqual(page.headers.map(h => h.id), ["future-original"]);
    assert.deepEqual(page.after, reflected.progress.after);
  } finally { await observer.worker.dispose(); await runner.worker.dispose(); await access?.dispose(); await x.f.clean(); }
});

// Exercise the private worker input directly, without adding SessionAccess or
// registration capabilities. current() reuses the real attachment's placement,
// configuration, exact installed mode and discovered-scope checks.
function maintenanceInput(x: Awaited<ReturnType<typeof fixture>>, a: { readonly access: SessionAccess; readonly scope: RuntimeScope },
  config = x.f.config, recordKind: "observation" | "reflection" = "observation", store = x.store, metadataCurrent = false) {
  const { access, scope } = a, configured = JSON.stringify(x.f.cfg);
  return { scope, identity: access.identity, store, config, recordKind, revision: "synthetic-maintenance",
    live() { if (access.signal.aborted || JSON.stringify(x.f.cfg) !== configured) throw Error("synthetic stale owner"); },
    async current() {
      // Delivery tests exercise prepareSessionOwnerMaintenance's own installed
      // mode proof on every renew. Avoid recursively doing that same proof in
      // its placement callback as well; still verify the real discovered scope.
      if (metadataCurrent) assert.ok((await access.discoverScopes()).some(s => JSON.stringify(s) === JSON.stringify(scope)));
      else await access.verifyInstalledExtraction!(scope);
      const { stateRoot, agentId, nativeStoreId } = access.identity;
      return { storePath: x.f.legacyStore, placement: { stateRoot, agentId, nativeStoreId } };
    },
    subscribe(invalidate: () => void) { access.signal.addEventListener("abort", invalidate); return () => access.signal.removeEventListener("abort", invalidate); },
    loadRendering: async () => orientationNative, loadCandidate: async () => orientationNative };
}
function maintenanceConfig(x: Awaited<ReturnType<typeof fixture>>, pressureTokens = 1) {
  x.f.cfg.plugins.entries["observational-memory"].config.memory = { pressureTokens, targetTokens: 1 };
  const parsed = parseOmConfig(x.f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
  return parsed.config;
}

test("private owner maintenance: both kinds reuse one measured mixed cut, exact budget and bounded checked constructor, without effects", async () => {
  const x = await fixture(true, 2, true); let access: SessionAccess | undefined;
  try {
    await ownerSeed(x, true, false, ["accepted one", "accepted two"]);
    const config = maintenanceConfig(x);
    for (const kind of ["observation", "reflection"] as const) {
      let snapshots = 0, bodies = 0, renders = 0, candidates = 0;
      const runtime: RuntimeStore = { ...x.store,
        async readOwnerActiveMemorySnapshot(r) { snapshots++; return x.store.readOwnerActiveMemorySnapshot(r); },
        async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); },
        read: async () => assert.fail("no terminal hydration"), readSourceBound: async () => assert.fail("no source hydration"),
        beginOwnerMaintenance: async () => assert.fail("no durable attempt"), publishOwnerMaintenance: async () => assert.fail("no publication"),
      };
      const a = await x.attach(runtime, { config }); access = a.access;
      const input = maintenanceInput(x, a, config, kind, runtime), before = await readFile(access.identity.databasePath);
      let measured: unknown;
      const prepared = await prepareSessionOwnerMaintenance({ ...input,
        loadRendering: async () => ({ async renderOwnerCurrentMemory(r) { renders++; measured = r; return orientationNative.renderOwnerCurrentMemory(r); } }),
        loadCandidate: async () => ({ async prepareInstalledMaintenanceCandidate(r) {
          candidates++; assert.equal(r.snapshot, (measured as typeof r).snapshot); assert.equal(r.bodies, (measured as typeof r).bodies);
          assert.deepEqual(new Set(r.snapshot.active.map(p => p.bounds.end.segment)), new Set(["history", "accepted"]));
          assert.equal(r.pressureTokens, "1"); assert.equal(r.targetTokens, "1"); assert.equal(r.recordKind, kind);
          assert.equal(r.maxCandidates, 64); assert.equal(r.maxCandidateTextBytes, 65536); assert.equal(r.maxOrientationRecords, 64);
          assert.equal(r.maxOrientationTextBytes, 65536); assert.equal(r.maxOutputBytes, ownerBytes);
          return orientationNative.prepareInstalledMaintenanceCandidate(r);
        } }),
      });
      assert.equal(prepared.status, "prepared"); if (prepared.status !== "prepared") assert.fail();
      assert.equal(snapshots, 1); assert.equal(bodies, 4); assert.equal(renders, 1); assert.equal(candidates, 1);
      assert.deepEqual(prepared.candidate.recorderRequest.binding.identity, prepared.pressure.identity);
      assert.equal(prepared.candidate.stage, `${kind}_maintenance`);
      assert.equal("prepareOwnerMaintenance" in access, false);
      assert.deepEqual(await readFile(access.identity.databasePath), before);
      const opposite = (measured as Parameters<typeof orientationNative.renderOwnerCurrentMemory>[0]).snapshot.active.find(p => p.header.kind !== kind)!;
      await assert.rejects(prepared.readKnown(opposite.header)); assert.equal(bodies, 4, "wrong kind refuses before body I/O");
      prepared.dispose(); assert.deepEqual(await prepared.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" });
      await access.dispose();
    }
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private owner maintenance: empty/equal/below trigger skip before constructor loading; uninstalled activation refuses before protected reads", async () => {
  for (const empty of [true, false]) {
    const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
    try {
      if (!empty) await ownerSeed(x);
      let config = maintenanceConfig(x), a = await x.attach(x.store, { config, loadOwnerMemoryRendering: async () => orientationNative }); access = a.access;
      const measured = await access.readOwnerMemoryPressure!(a.scope); await access.dispose();
      for (const trigger of empty ? [1] : [measured.estimatedTokens, measured.estimatedTokens + 1]) {
        config = maintenanceConfig(x, trigger); a = await x.attach(x.store, { config }); access = a.access;
        const before = await readFile(access.identity.databasePath);
        const result = await prepareSessionOwnerMaintenance({ ...maintenanceInput(x, a, config), loadCandidate: async () => assert.fail("skip must not construct recorder") });
        assert.equal(result.status, "skipped"); assert.equal(result.pressure.underPressure, false);
        assert.deepEqual(await readFile(access.identity.databasePath), before); await access.dispose();
      }
    } finally { await access?.dispose(); await x.f.clean(); }
  }
  const x = await fixture(false, 2, false); let access: SessionAccess | undefined;
  try {
    const config = maintenanceConfig(x), a = await x.attach(x.store, { config }); access = a.access;
    await assert.rejects(prepareSessionOwnerMaintenance({ ...maintenanceInput(x, a, config), store: { ...x.store,
      readOwnerRecordBound: async () => assert.fail("uninstalled protected read") } }));
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private owner maintenance: fixed-cut membership gates exact reads, inactive evidence is not implicitly registered, unrelated revisions are allowed", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x, false, false, ["one", "two"]), config = maintenanceConfig(x);
    const scoped = { databasePath: owned.databasePath, scope: owned.scope };
    const examined = ok(await x.store.prepareOwnerReflector({ ...scoped, expected: owned.expected, limit: 64, maxBytes: ownerBytes }));
    ok(await x.store.commitOwnerReflector({ ...scoped, input: examined, batchId: "synthetic-examination", records: [] }));
    const snapshot = ok(await x.store.readOwnerActiveMemorySnapshot({ ...scoped, owner: owned.expected.owner, window: owned.expected.activeWindow, upperRevision: null }));
    const removed = snapshot.active[1], bodies = await Promise.all(snapshot.active.map(async p => ok(await x.store.readOwnerRecordBound({ ...scoped, header: p.header, upperRevision: snapshot.cut, maxBytes: ownerBytes }))!));
    // Synthetic durable removal is setup only. Preparation/read must make no writes.
    const attempt = ok(await x.store.beginOwnerMaintenance({ ...scoped, snapshot, kind: "observation", attemptId: "synthetic-removal",
      identity: { pressure: "1", target: "1", renderer: "om-owner-memory-jsonl-v1", estimator: "utf8-ceil-div4-v1", policy: "synthetic", operatorRetry: null } }));
    const proposal = { attempt, snapshot, batchId: "synthetic-removal", fullyRead: [{ record: removed, state: "active" as const, event: null }], additions: [],
      changes: [{ recordId: removed.header.id, action: { action: "remove" as const, reason: "low_value" as const, rationale: "synthetic setup", replacements: [] } }] };
    const comparison = await orientationNative.compareOwnerMaintenance({ snapshot, bodies, proposal, supportBodies: [bodies[1]], targetTokens: "1" });
    assert.equal(comparison.status, "owner_compared"); if (comparison.status !== "owner_compared") assert.fail(JSON.stringify(comparison));
    ok(await x.store.publishOwnerMaintenance({ ...scoped, proposal, expectedComparedDigest: comparison.result.proposalDigest }));
    let bodyReads = 0, memberships = 0;
    const runtime: RuntimeStore = { ...x.store,
      async readOwnerRecordBound(r) { bodyReads++; return x.store.readOwnerRecordBound(r); },
      async readOwnerMemberships(r) { memberships++; return x.store.readOwnerMemberships(r); } };
    const a = await x.attach(runtime, { config }); access = a.access;
    const prepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, a, config, "observation", runtime));
    if (prepared.status !== "prepared") assert.fail();
    const before = await readFile(scoped.databasePath), initialReads = bodyReads;
    const active = await prepared.readKnown(snapshot.active[0].header); assert.equal(active.membership.state, "active");
    const read = await prepared.readKnown(removed.header); assert.equal(read.membership.state, "removed"); assert.deepEqual(read.body, bodies[1]);
    assert.equal(memberships, 2); assert.equal(bodyReads, initialReads + 2);
    const inactiveNode = await prepared.readNode(removed.header.id); assert.ok(inactiveNode);
    assert.equal(inactiveNode.membership.state, "removed"); assert.deepEqual(inactiveNode.record, read.body.record);
    assert.equal("body" in inactiveNode, false, "inspection never adopts the citable-support shape");
    const mismatched: RuntimeStore = { ...runtime, async readOwnerMemberships(r) {
      const reply = await x.store.readOwnerMemberships(r);
      return reply.status === "ok" ? { ...reply, result: reply.result.map(m => ({ ...m, state: "removed" as const, event: read.membership.event })) } : reply;
    } };
    const mismatch = await prepareSessionOwnerMaintenance(maintenanceInput(x, a, config, "observation", mismatched)); if (mismatch.status !== "prepared") assert.fail();
    const mismatchReads = bodyReads; await assert.rejects(mismatch.readKnown(snapshot.active[0].header)); assert.equal(bodyReads, mismatchReads, "active membership must correspond to the measured snapshot");
    assert.equal((await prepared.candidate.recorder.preflight([removed.header.id])).status, "error", "protected read is not recorder registration");
    // Invalid/foreign/restricted substitutions never reach protected body I/O.
    for (const header of [{ ...removed.header, integrityDigest: "0".repeat(64) }, { ...removed.header, owner: { ...removed.header.owner, sessionId: "foreign" } },
      { ...removed.header, admittedClassification: { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "restricted" } }]) {
      const next = await prepareSessionOwnerMaintenance(maintenanceInput(x, a, config, "observation", runtime)); if (next.status !== "prepared") assert.fail();
      const count = bodyReads; await assert.rejects(next.readKnown(header as typeof removed.header)); assert.equal(bodyReads, count);
      assert.deepEqual(await next.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" }, "read refusal abandons recorder");
    }
    assert.deepEqual(await readFile(scoped.databasePath), before);
    // A real unrelated capture changes graph revision, not this owner's finite cut.
    const turn = x.f.turn("future"); Object.assign(turn.admission, { entryId: "future-user", rawSeq: 4, activeMessagePosition: 4, effectiveParentId: "terminal", logicalTurnId: "future" });
    Object.assign(turn.terminal, { entryId: "future-end", rawSeq: 5, activeMessagePosition: 5, effectiveParentId: "future-user" });
    const captured = ownTurn(turn);
    ok(await x.store.capture({ ...scoped, target: descriptor(captured, owned.scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: captured.messagesJson }));
    await prepared.renew(); assert.deepEqual((await prepared.readKnown(removed.header)).membership, read.membership);
    assert.equal((await prepared.candidate.recorder.registerFullReads([read])).status, "ok");
    assert.equal((await prepared.candidate.recorder.preflight([removed.header.id])).status, "ok");
    const next = ok(await x.store.prepareInstalledObserver({ ...scoped, expected: owned.expected, maxBytes: ownerBytes })); if (next.status !== "ready") assert.fail();
    ok(await x.store.commitInstalledObserver({ ...scoped, expected: owned.expected, input: next.input, batchId: "future-original",
      records: [priorRecord("future-original", "future memory", { kind: "observation", sources: [next.input.messages[0].binding.source] })] }));
    const future = ok(await x.store.readOwnerActiveMemorySnapshot({ ...scoped, owner: owned.expected.owner, window: owned.expected.activeWindow, upperRevision: null })).active.find(p => p.header.id === "future-original")!;
    const readsBeforeFuture = bodyReads; assert.equal(await prepared.readNode(future.header.id), null, "newer roots are absent at the frozen cut");
    await assert.rejects(prepared.readKnown(future.header)); assert.equal(bodyReads, readsBeforeFuture, "future headers never authorize reads at the frozen cut");
    prepared.dispose();
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private owner maintenance exact reader: actual reset archives retain true membership; genuine restricted headers refuse without body I/O", async () => {
  for (const labeled of [false, true]) {
    const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
    try {
      const owned = await ownerSeed(x, false, labeled), a = await x.attach(); access = a.access;
      const header = ok(await x.store.readOwnerActiveMemorySnapshot({ databasePath: owned.databasePath, scope: a.scope,
        owner: owned.expected.owner, window: owned.expected.activeWindow, upperRevision: null })).active[0].header;
      assert.equal((await x.store.resetLocator({ databasePath: owned.databasePath, locator: access.locator })).status, "ok");
      let bodies = 0;
      // Reset deliberately has no installed writer route. Test only the shared
      // exact-reader primitive, never bypass that preparation refusal.
      const base = maintenanceInput(x, a), input = { ...base,
        async current() { await access!.discoverScopes(); const { stateRoot, agentId, nativeStoreId } = access!.identity;
          return { storePath: x.f.legacyStore, placement: { stateRoot, agentId, nativeStoreId } }; },
        store: { ...x.store, async readOwnerRecordBound(r: Parameters<RuntimeStore["readOwnerRecordBound"]>[0]) { bodies++; return x.store.readOwnerRecordBound(r); } } };
      const before = await readFile(owned.databasePath), memory = await collectSessionOwnerMemory(input);
      assert.deepEqual(memory.captured.snapshot.active, []);
      if (labeled) { await assert.rejects(memory.readKnown(header, "observation")); assert.equal(bodies, 0); }
      else { const result = await memory.readKnown(header, "observation"); assert.equal(result.membership.state, "archived_by_reset"); assert.equal(result.membership.event, null); assert.equal(result.body.record.text, "whole prior memory"); assert.equal(bodies, 1); }
      assert.deepEqual(await readFile(owned.databasePath), before);
      await assert.rejects(prepareSessionOwnerMaintenance(base), "reset cannot invent an installed activation");
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("private owner maintenance: mismatched digest, kind or stage abandons the constructor-owned recorder", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    await ownerSeed(x); const config = maintenanceConfig(x), a = await x.attach(x.store, { config }); access = a.access;
    const before = await readFile(access.identity.databasePath);
    for (const mismatch of ["digest", "kind", "stage"] as const) {
      let abandoned = 0;
      await assert.rejects(prepareSessionOwnerMaintenance({ ...maintenanceInput(x, a, config), loadCandidate: async () => ({ async prepareInstalledMaintenanceCandidate(r) {
        const c = await orientationNative.prepareInstalledMaintenanceCandidate(r); if (c.status !== "candidate") return c;
        const binding = c.recorderRequest.binding;
        return { ...c, stage: mismatch === "stage" ? "reflection_maintenance" : c.stage,
          recorderRequest: { ...c.recorderRequest, binding: { ...binding,
            recordKind: mismatch === "kind" ? "reflection" : binding.recordKind,
            identity: mismatch === "digest" ? { ...binding.identity, snapshotDigest: "0".repeat(64) } : binding.identity } },
          recorder: { ...c.recorder, abandon() { abandoned++; c.recorder.abandon(); } } };
      } }) }));
      assert.equal(abandoned, 1);
    }
    assert.deepEqual(await readFile(access.identity.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

// Existing native accounting hooks, exercised synthetically without dispatch.
async function privateDeliveryTool(prepared: Extract<Awaited<ReturnType<typeof prepareSessionOwnerMaintenance>>, { status: "prepared" }>, scope: RuntimeScope,
  options: { cap?: number; deny?: "source" | "dynamic"; denySourceId?: string; legacyHost?: boolean; legacyPolicy?: boolean; cancelled?: () => boolean; substituteContext?: boolean; beforeGrant?: () => Promise<void> } = {}) {
  const worker = { agentId: "private-maintenance-worker", provider: "synthetic", model: "synthetic" }, invocationId = "private-native-invocation";
  const c = prepared.candidate, initial = maintenanceDisclosureRequest(c, { ...scope, nativeGeneration: scope.nativeGeneration ?? undefined }, worker);
  const ledger = createMaintenanceInputLedger({ body: c.body, tools: c.tools, maxTurns: 64 });
  const event = { runId: invocationId, sessionId: "private-worker-session", provider: worker.provider, model: worker.model, systemPrompt: c.systemPrompt, prompt: c.body,
    historyMessages: [], imagesCount: 0, tools: c.tools.map(t => ({ name: t.name, parameters: t.inputSchema })) };
  ledger.initial(event, observePreparedInput(event, c)); ledger.message({ message: { role: "user", content: [{ type: "text", text: c.body }] } });
  const grants: InstalledMaintenanceToolDeliveryRequest[] = [], delivered: string[] = [], issued = new Set<string>(); let ordinal = 0;
  const host: PolicyHost = { apiVersion: 3, installedMaintenanceDisclosureVersion: 1, ...(options.legacyHost ? {} : { installedMaintenanceToolDeliveryVersion: 1 }),
    resolvePolicyContext(s) { return { scope: options.substituteContext ? { ...s, sessionId: "substituted" } : s, policyRevision: "synthetic-delivery", classificationMode: "not_configured", trustedCaller: "observational-memory" }; },
    async authorizeAccess(binding) {
      const r = binding.request;
      if (r.action === "installed_maintenance_disclosure") return { status: deliveryHash("expected", r) === deliveryHash("expected", initial) ? "allowed" : "denied" };
      if (r.action !== "installed_maintenance_tool_delivery") return { status: "denied" };
      grants.push(r); const d = r.delivery; await options.beforeGrant?.();
      const selected = d.evidence.find(e => e.key === d.selected);
      return { status: deliveryHash("expected", d.initial) === deliveryHash("expected", initial) && d.invocationId === invocationId && issued.has(d.callId)
        && d.tool === "read_memory" && options.deny !== "dynamic" && !(options.deny === "source" && d.part === "source")
        && !(d.part === "source" && selected?.kind === "terminal_source" && selected.sourceId === options.denySourceId) ? "allowed" : "denied" };
    }, attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
  const policy = standalonePolicyFactory.create(), { installedMaintenanceToolDeliveryVersion: _dynamic, ...oldPolicy } = policy;
  const tool = await createInstalledMaintenanceReadTool({ prepared, scope, worker, invocationId, host,
    ...(options.legacyPolicy ? { policyFactory: { apiVersion: 3, create: () => oldPolicy } as const } : {}),
    current() { if (options.cancelled?.()) throw Error("synthetic cancelled"); },
    ledger: { claim: ledger.claim, fits: text => ledger.fits(text) && Buffer.byteLength(text) <= (options.cap ?? 16384), deliver(id, name, text) { delivered.push(text); ledger.deliver(id, name, text); } } });
  const callable: NativeStageTool = tool; assert.equal(callable.label, "Read memory");
  assert.throws(() => callable.prepareArguments({ ids: ["record"], scope }), /^Error: invalid_tool_arguments$/);
  function issue(args: unknown) {
    const callId = `call_private_${++ordinal}|fc_private_${ordinal}`; issued.add(callId);
    const m = { provider: worker.provider, model: worker.model, contextTokenBudget: 131072 };
    ledger.model(m, false); ledger.model(m, true);
    ledger.message({ message: { role: "assistant", content: [{ type: "toolCall", id: callId, name: "read_memory", arguments: args }], api: "openai-responses", provider: worker.provider, model: worker.model, stopReason: "toolUse",
      diagnostics: [{ type: "openai_responses_terminal", timestamp: 1, details: { eventType: "response.completed", stopReason: "toolUse", endTurn: "absent" } }],
      usage: { input: 80, output: 20, cacheRead: 20, cacheWrite: 0, totalTokens: 120, usageReport: { state: "available" }, contextUsage: { state: "available", promptTokens: 100, totalTokens: 120 } } } });
    return callId;
  }
  async function call(args: unknown, signal?: AbortSignal) {
    const callId = issue(args), result = await callable.execute(callId, args, signal), text = result.content[0].text;
    assert.equal(delivered.at(-1), text, "ledger receives exactly the returned text, not an estimate or alternate serialization");
    ledger.message({ message: { role: "toolResult", toolCallId: callId, toolName: "read_memory", content: result.content, isError: false } });
    const grant = grants.find(g => g.delivery.callId === callId)!;
    assert.equal(grant.delivery.outputDigest, inputHash(text)); assert.equal(grant.delivery.outputBytes, Buffer.byteLength(text));
    return JSON.parse(text);
  }
  return { tool, call, issue, grants, delivered, host };
}

test("private maintenance delivery: actual mixed-origin traversal, exact text accounting, bounded continuation and registered full support", async () => {
  const x = await fixture(true, 2, true, true); let access: SessionAccess | undefined;
  try {
    for (const e of x.events) delete (e as { timestamp?: number }).timestamp;
    x.events[1].message.content = "selected fragment only ".repeat(500);
    const a = await x.attach(); access = a.access;
    const scoped = { databasePath: access.identity.databasePath, scope: a.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    await access.intakeHistory!(a.scope);
    const whole = await access.prepareHistoricalObserver!(a.scope); if (whole.kind !== "whole") assert.fail();
    const eventRaw = whole.input.entries[0].rawJson;
    ok(await x.store.commitInstalledHistoricalObserver({ ...owned, scope: whole.input.descriptor.scope, batchId: "delivery-event", input: { ...whole.input, entries: [whole.input.entries[0]], endOrdinal: "1", limit: 1 },
      dispositions: [whole.dispositions[0]], records: [priorRecord("delivery-event", "event observation", { kind: "observation", sources: [whole.input.entries[0].source] })] }));
    const second = await access.prepareHistoricalObserver!(a.scope); if (second.kind !== "whole") assert.fail();
    const entry = second.input.entries[0], selection = second.sources[0].fields;
    const planned = await orientationNative.planHistoricalFragments({ scope: second.input.descriptor.scope, descriptor: second.input.descriptor, entry, selection,
      selectionProfile: "openclaw-2026.11.5/historical-event-v1", contextPaths: selection.valuePaths.filter(p => JSON.stringify(p) !== '["message","content"]'), sourceEnvelopeMaxBytes: "4096" });
    if (planned.status !== "ok") assert.fail(JSON.stringify(planned)); const plan = planned.result; assert.ok(plan.fragments.length > 1);
    for (let i = 0; i < plan.fragments.length; i++) ok(await x.store.commitInstalledHistoricalObserverFragment({ ...owned, scope: second.input.descriptor.scope, batchId: `delivery-fragment-${i}`,
      input: { descriptor: second.input.descriptor, expectedStageRevision: String(i + 1), entry, plan, fragmentIndex: String(i) },
      records: i === 0 ? [priorRecord("delivery-fragment", "fragment observation", { kind: "observation", sources: [{ ...entry.source, entryId: plan.fragments[0].fragmentId, contentDigest: plan.fragments[0].bodyDigest }] })] : [] }));
    const history = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
    ok(await x.store.commitOwnerReflector({ ...scoped, input: history, batchId: "delivery-history-reflections", records: [
      priorRecord("delivery-inactive", "new complete inactive support", { kind: "reflection", observationIds: ["delivery-event", "delivery-fragment"] }),
      priorRecord("delivery-oversized", "z".repeat(20000), { kind: "reflection", observationIds: ["delivery-event"] })] }));
    const accepted = ok(await x.store.prepareInstalledObserver({ ...owned, maxBytes: ownerBytes })); if (accepted.status !== "ready") assert.fail();
    ok(await x.store.commitInstalledObserver({ ...owned, input: accepted.input, batchId: "delivery-accepted", records: [priorRecord("delivery-accepted", "accepted observation", { kind: "observation", sources: [accepted.input.messages[0].binding.source] })] }));
    const livePage = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
    ok(await x.store.commitOwnerReflector({ ...scoped, input: livePage, batchId: "delivery-live-reflection", records: [priorRecord("delivery-live-root", "live reflection", { kind: "reflection", observationIds: ["delivery-accepted"] })] }));
    const snapshot = ok(await x.store.readOwnerActiveMemorySnapshot({ ...scoped, owner: expected.owner, window: "1", upperRevision: null }));
    const bodies = await Promise.all(snapshot.active.map(async p => { const b = ok(await x.store.readOwnerRecordBound({ ...scoped, header: p.header, upperRevision: snapshot.cut, maxBytes: ownerBytes })); assert.ok(b); return b; }));
    const removed = snapshot.active.filter(p => ["delivery-inactive", "delivery-oversized"].includes(p.header.id));
    const attempt = ok(await x.store.beginOwnerMaintenance({ ...scoped, snapshot, kind: "reflection", attemptId: "delivery-remove", identity: { pressure: "1", target: "1", renderer: "om-owner-memory-jsonl-v1", estimator: "utf8-ceil-div4-v1", policy: "synthetic", operatorRetry: null } }));
    const proposal = { attempt, snapshot, batchId: "delivery-remove", fullyRead: removed.map(record => ({ record, state: "active" as const, event: null })), additions: [], changes: removed.map(p => ({ recordId: p.header.id, action: { action: "remove" as const, reason: "low_value" as const, rationale: "synthetic setup", replacements: [] } })) };
    const compared = await orientationNative.compareOwnerMaintenance({ snapshot, bodies, proposal, supportBodies: bodies.filter(b => removed.some(p => p.header.id === b.header.id)), targetTokens: "1" }); if (compared.status !== "owner_compared") assert.fail(JSON.stringify(compared));
    ok(await x.store.publishOwnerMaintenance({ ...scoped, proposal, expectedComparedDigest: compared.result.proposalDigest }));
    await access.dispose(); const config = maintenanceConfig(x), attached = await x.attach(x.store, { config }); access = attached.access;
    const prepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, attached, config, "reflection", x.store, true)); if (prepared.status !== "prepared") assert.fail();
    assert.equal((await prepared.candidate.recorder.preflight(["delivery-inactive"])).status, "error");
    const before = await readFile(scoped.databasePath), h = await privateDeliveryTool(prepared, attached.scope, { cap: 5500 });
    const roots = ["delivery-inactive", "delivery-live-root"], nodes: any[] = []; let cursor: string | undefined, pages = 0;
    do {
      const page = await h.call({ ids: roots, ...(cursor ? { cursor } : {}) }); assert.equal(page.status, "ok"); nodes.push(...page.page.nodes); cursor = page.cursor; pages++;
      if (cursor) {
        assert.equal(page.complete, false);
        if (pages === 1) {
          assert.equal((await h.call({ ids: ["different-roots"], cursor })).code, "invalid_cursor");
          const otherPrepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, attached, config, "reflection", x.store, true)); if (otherPrepared.status !== "prepared") assert.fail();
          const other = await privateDeliveryTool(otherPrepared, attached.scope);
          assert.equal((await other.call({ ids: roots, cursor })).code, "invalid_cursor", "another invocation cannot consume this cursor"); other.tool.dispose();
        }
      } else assert.equal(page.complete, true);
      assert.ok(pages < 10);
    } while (cursor);
    assert.ok(pages > 1); assert.ok(pages < 10);
    const sources = nodes.filter(n => n.kind === "source"); assert.equal(sources.length, 3);
    assert.equal(sources.find(n => n.representation === "accepted").rawJson, accepted.input.messages[0].rawJson);
    assert.equal(sources.find(n => n.representation === "accepted").rawJson.includes("invented complete accepted answer"), false);
    assert.equal(sources.find(n => n.representation === "historical_event").rawJson, eventRaw);
    const fragment = sources.find(n => n.representation === "historical_fragment"); assert.ok(fragment); assert.notEqual(fragment.rawJson, entry.rawJson);
    assert.equal(createHash("sha256").update("om-historical-fragment-body-v1\0").update(fragment.rawJson).digest("hex"), plan.fragments[0].bodyDigest);
    assert.equal(fragment.provenance.acceptance, "acceptance_unknown"); assert.equal("scope" in fragment, false);
    assert.equal((await prepared.candidate.recorder.preflight(["delivery-inactive"])).status, "ok", "actual recorder admits newly returned inactive own-kind support");
    assert.equal((await prepared.candidate.recorder.preflight(["delivery-event"])).status, "error", "cross-kind inspection is not proposal support");
    const oversized = await h.call({ ids: ["delivery-oversized"] }); assert.equal(oversized.complete, false); assert.equal(oversized.page.nodes[0].status, "too_large");
    assert.equal((await prepared.candidate.recorder.preflight(["delivery-oversized"])).status, "error");
    const missing = await h.call({ ids: ["absent"] }); assert.equal(missing.complete, false); assert.equal(missing.page.nodes[0].status, "missing");
    const stale = await h.call({ ids: roots, cursor: "foreign-or-consumed" }); assert.equal(stale.code, "invalid_cursor");
    const receipt = h.tool.receipt(); assert.equal(receipt.meaning, "authorized-return-not-provider-consumption");
    assert.equal(JSON.stringify(receipt).includes("new complete inactive support"), false);
    assert.equal(h.grants.filter(g => g.delivery.part === "source").some(g => g.manifest[0].scope.nativeGeneration === undefined), true);
    assert.equal(h.grants.filter(g => g.delivery.part === "source").some(g => g.manifest[0].scope.nativeGeneration === attached.scope.nativeGeneration), true);
    await h.tool.renew(); assert.deepEqual(await readFile(scoped.databasePath), before);
    // Specific delivery and route substitutions cannot reuse a real grant.
    const grant = h.grants.find(g => g.delivery.part === "owner")!, bound = grant.manifest[0].scope;
    for (const change of [(r: any) => { r.delivery.outputDigest = "0".repeat(64); }, (r: any) => { r.delivery.initial.disclosure.worker.model = "substituted"; }, (r: any) => { r.delivery.callId = "call_other"; }, (r: any) => { r.delivery.initial.disclosure.candidateDigest = "0".repeat(64); }]) {
      const changed = structuredClone(grant); change(changed); let effects = 0;
      const made = createPolicyBoundary(bound, { ...h.host, authorizeAccess: (b: any) => ({ status: deliveryHash("exact", b.request) === deliveryHash("exact", grant) ? "allowed" : "denied" }) }); if (made.status !== "allowed") assert.fail();
      assert.notEqual((await made.value.guard(changed, () => { effects++; })).status, "allowed"); assert.equal(effects, 0); made.value.dispose();
    }
    const approved = h.host.authorizeAccess;
    h.host.authorizeAccess = b => b.request.action === "installed_maintenance_tool_delivery" ? { status: "denied" } : approved.call(h.host, b);
    await assert.rejects(h.tool.renew(), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
    assert.deepEqual(await prepared.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" }, "clean-terminal renewal revocation abandons support");
    await assert.rejects(h.tool.execute("call_closed", { ids: roots }));
    const deniedPrepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, attached, config, "reflection", x.store, true)); if (deniedPrepared.status !== "prepared") assert.fail();
    let registrations = 0;
    const denied = await privateDeliveryTool({ ...deniedPrepared, candidate: { ...deniedPrepared.candidate, recorder: { ...deniedPrepared.candidate.recorder,
      async registerFullReads(reads) { registrations++; return deniedPrepared.candidate.recorder.registerFullReads(reads); } } } }, attached.scope, { denySourceId: plan.fragments[0].fragmentId });
    await assert.rejects(denied.call({ ids: roots })); assert.equal(denied.delivered.length, 0); assert.equal(registrations, 0);
    assert.equal(denied.grants.some(g => g.delivery.part === "source"), true);
    assert.deepEqual(await readFile(scoped.databasePath), before);
    const failedPrepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, attached, config, "reflection", x.store, true)); if (failedPrepared.status !== "prepared") assert.fail();
    const failed = await privateDeliveryTool({ ...failedPrepared, candidate: { ...failedPrepared.candidate, recorder: { ...failedPrepared.candidate.recorder,
      async registerFullReads() { throw Error("sensitive command exception must not escape"); } } } }, attached.scope);
    await assert.rejects(failed.call({ ids: ["delivery-inactive"] }), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
    assert.equal(failed.delivered.length, 1, "reservation is not refunded after recorder failure, but no tool result returns");
    assert.deepEqual(await failedPrepared.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" });
    assert.deepEqual(await readFile(scoped.databasePath), before);
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private maintenance delivery: missing grants, cancelled calls, substituted bytes/routes and call arguments withhold output and support", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    await ownerSeed(x); const config = maintenanceConfig(x), a = await x.attach(x.store, { config }); access = a.access;
    for (const mode of ["legacy_host", "legacy_policy", "dynamic", "source", "cancel", "bytes", "call", "arguments", "route", "loose_scope", "scope_constructor", "candidate_constructor", "signal", "late_signal"] as const) {
      const p = await prepareSessionOwnerMaintenance(maintenanceInput(x, a, config, "observation", x.store, true)); if (p.status !== "prepared") assert.fail();
      let registrations = 0, cancelled = false;
      const prepared = { ...p, candidate: { ...p.candidate, recorder: { ...p.candidate.recorder,
        async registerFullReads(reads: Parameters<typeof p.candidate.recorder.registerFullReads>[0]) { registrations++; return p.candidate.recorder.registerFullReads(reads); } } },
        ...(mode === "bytes" ? { async readNode(id: string) { const node = await p.readNode(id); return node ? { ...node, record: { ...node.record, text: "substituted bytes" } } : null; } } : {}) };
      const entered = gate(), release = gate();
      const options = { legacyHost: mode === "legacy_host", legacyPolicy: mode === "legacy_policy", cancelled: () => cancelled,
        deny: mode === "dynamic" ? "dynamic" as const : mode === "source" ? "source" as const : undefined, substituteContext: false,
        ...(mode === "cancel" || mode === "late_signal" ? { async beforeGrant() { entered.release(); await release.promise; } } : {}) };
      const h = await privateDeliveryTool(prepared, a.scope, options);
      const before: Buffer = await readFile(access.identity.databasePath);
      if (mode === "route") options.substituteContext = true;
      const args = { ids: ["live-prior-0"] };
      if (mode === "cancel" || mode === "late_signal") {
        const controller = new AbortController(), pending = h.call(args, controller.signal), rejected = assert.rejects(pending, /^Error: OM_MAINTENANCE_READ_REFUSED$/);
        await entered.promise;
        if (mode === "late_signal") controller.abort(); else { p.dispose(); cancelled = true; }
        release.release(); await rejected;
      } else if (mode === "signal") {
        const callId = h.issue(args), controller = new AbortController(); controller.abort();
        await assert.rejects(h.tool.execute(callId, args, controller.signal), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
      } else if (mode === "scope_constructor" || mode === "candidate_constructor") {
        await assert.rejects(createInstalledMaintenanceReadTool({ prepared: mode === "candidate_constructor" ? { ...prepared, candidate: { ...prepared.candidate, body: "substituted initial body" } } : prepared,
          scope: mode === "scope_constructor" ? { ...a.scope, sessionId: "foreign" } : a.scope, worker: { agentId: "private-maintenance-worker", provider: "synthetic", model: "synthetic" }, invocationId: "private-native-invocation",
          host: h.host, current() {}, ledger: { claim() { assert.fail("constructor must not claim"); }, fits: () => false, deliver() { assert.fail("constructor must not deliver"); } } }), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
      } else if (mode === "call" || mode === "arguments") {
        const callId = h.issue(args);
        await assert.rejects(h.tool.execute(mode === "call" ? callId.split("|")[0] : callId, mode === "arguments" ? { ids: ["different"] } : args), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
      } else await assert.rejects(h.call(mode === "loose_scope" ? { ...args, scope: a.scope } : args), /^Error: OM_MAINTENANCE_READ_REFUSED$/);
      assert.equal(h.delivered.length, 0, mode); assert.equal(registrations, 0, mode); assert.equal(access.signal.aborted, false);
      assert.deepEqual(await p.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" });
      assert.deepEqual(await readFile(access.identity.databasePath), before); h.tool.dispose();
    }
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private exact lineage: invocation-only dispose between metadata and body prevents every subsequent native read", async () => {
  for (const phase of ["known", "node", "terminal"] as const) {
    const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
    try {
      const owned = await ownerSeed(x), config = maintenanceConfig(x), entered = gate(), release = gate();
      let held = false; const calls: string[] = [];
      const runtime = Object.fromEntries(Object.entries(x.store).map(([name, method]) => [name, async (...args: unknown[]) => {
        calls.push(name); const result = await (method as (...args: unknown[]) => Promise<unknown>)(...args);
        if (held && name === (phase === "known" ? "readOwnerMemberships" : phase === "node" ? "readOwnerRecordHeader" : "readTerminalSourceHeader")) { entered.release(); await release.promise; }
        return result;
      }])) as unknown as RuntimeStore;
      const a = await x.attach(runtime, { config }); access = a.access;
      const prepared = await prepareSessionOwnerMaintenance(maintenanceInput(x, a, config, "observation", runtime)); if (prepared.status !== "prepared") assert.fail();
      const header = ok(await x.store.readOwnerActiveMemorySnapshot({ databasePath: owned.databasePath, scope: a.scope, owner: owned.expected.owner, window: "1", upperRevision: prepared.pressure.identity.cut })).active[0].header;
      const node = phase === "terminal" ? await prepared.readNode(header.id) : null; if (phase === "terminal" && !node) assert.fail();
      const before = await readFile(owned.databasePath); held = true;
      const pending = phase === "known" ? prepared.readKnown(header) : phase === "node" ? prepared.readNode(header.id) : prepared.readEdge(node!, 0);
      const rejected = assert.rejects(pending); await entered.promise;
      prepared.dispose(); assert.equal(access.signal.aborted, false, "outer session remains live"); const atDispose = calls.length;
      release.release(); await rejected;
      assert.equal(calls.length, atDispose, "no native call after invocation disposal, not merely a withheld late result");
      assert.deepEqual(await prepared.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" });
      assert.deepEqual(await readFile(owned.databasePath), before);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});

test("private exact lineage: frozen mixed-origin roots and verified edges inspect both kinds without proposal support or raw siblings", async () => {
  const x = await fixture(true, 2, true, true); let access: SessionAccess | undefined;
  try {
    for (const event of x.events) delete (event as { timestamp?: number }).timestamp;
    x.events[1].message.content = "fragment-only protected synthetic content ".repeat(4000);
    const initial = await x.attach(); access = initial.access;
    const scoped = { databasePath: access.identity.databasePath, scope: initial.scope }, expected = ok(await x.store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    await access.intakeHistory!(initial.scope);
    const whole = await access.prepareHistoricalObserver!(initial.scope); if (whole.kind !== "whole") assert.fail();
    const eventRaw = whole.input.entries[0].rawJson;
    ok(await x.store.commitInstalledHistoricalObserver({ ...owned, scope: whole.input.descriptor.scope, batchId: "lineage-event", input: whole.input, dispositions: whole.dispositions,
      records: [priorRecord("lineage-event", "event observation", { kind: "observation", sources: [whole.input.entries[0].source] })] }));
    let parentRaw = "", fragmentId = "";
    for (let i = 0; ; i++) {
      const unit = await access.prepareHistoricalObserver!(initial.scope); if (unit.kind !== "fragment") assert.fail();
      parentRaw = unit.input.entry.rawJson; fragmentId = "lineage-fragment";
      ok(await x.store.commitInstalledHistoricalObserverFragment({ ...owned, scope: unit.input.descriptor.scope, batchId: `lineage-fragment-${i}`, input: unit.input,
        records: i === 0 ? [priorRecord(fragmentId, "fragment observation", { kind: "observation", sources: [unit.sources[0].source] })] : [] }));
      if (i === unit.input.plan.fragments.length - 1) break;
    }
    const history = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
    ok(await x.store.commitOwnerReflector({ ...scoped, batchId: "lineage-history-reflection", input: history,
      records: [priorRecord("lineage-history-reflection", "history reflection", { kind: "reflection", observationIds: ["lineage-event", fragmentId] })] }));
    const accepted = ok(await x.store.prepareInstalledObserver({ ...owned, maxBytes: ownerBytes })); if (accepted.status !== "ready") assert.fail();
    ok(await x.store.commitInstalledObserver({ ...owned, batchId: "lineage-live", input: accepted.input,
      records: [priorRecord("lineage-live", "accepted observation", { kind: "observation", sources: [accepted.input.messages[0].binding.source] })] }));
    const livePage = ok(await x.store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes: ownerBytes }));
    ok(await x.store.commitOwnerReflector({ ...scoped, batchId: "lineage-live-reflection", input: livePage,
      records: [priorRecord("lineage-live-reflection", "accepted reflection", { kind: "reflection", observationIds: ["lineage-live"] })] }));
    await access.dispose();
    const config = maintenanceConfig(x); let snapshots = 0, recordBodies = 0, terminalBodies = 0;
    const runtime: RuntimeStore = { ...x.store,
      async readOwnerActiveMemorySnapshot(r) { snapshots++; return x.store.readOwnerActiveMemorySnapshot(r); },
      async readOwnerRecordBound(r) { recordBodies++; return x.store.readOwnerRecordBound(r); },
      async readTerminalSourceBound(r) { terminalBodies++; return x.store.readTerminalSourceBound(r); },
      page: async () => assert.fail("no owner graph scan"), readOwnerRecordHeaders: async () => assert.fail("no owner index scan") };
    const a = await x.attach(runtime, { config }); access = a.access;
    const input = maintenanceInput(x, a, config, "reflection", runtime), prepared = await prepareSessionOwnerMaintenance(input); if (prepared.status !== "prepared") assert.fail();
    const before = await readFile(scoped.databasePath), checkpoints = await Promise.all([x.store.readCheckpoint(scoped), x.store.readOwnerReflectorProgress(owned), x.store.readInstalledObserverProgress(owned)]);
    assert.equal(snapshots, 1);
    assert.equal(await prepared.readNode("absent"), null);
    const liveRoot = await prepared.readNode("lineage-live-reflection"); assert.ok(liveRoot);
    const live = await prepared.readEdge(liveRoot, 0); if (live.kind !== "memory") assert.fail();
    assert.equal(live.header.kind, "observation"); assert.equal(live.membership.state, "active"); assert.equal("body" in live, false);
    const message = await prepared.readEdge(live, 0); if (message.kind !== "terminal") assert.fail();
    assert.equal(message.body, accepted.input.messages[0].rawJson); assert.equal(message.body.includes("invented complete accepted answer"), false);
    assert.equal(message.header.reference.scope.nativeGeneration, initial.scope.nativeGeneration);
    assert.deepEqual(message.integrityManifest.slice(0, 2).map(v => [v.kind, v.id]), [["read", accepted.input.target.advancementId], ["source", accepted.input.messages[0].binding.source.entryId]]);
    const root = await prepared.readNode("lineage-history-reflection"); assert.ok(root);
    for (const slot of [0, 1]) {
      const record = await prepared.readEdge(root, slot); if (record.kind !== "memory") assert.fail();
      const terminal: OwnerMemoryNode | OwnerTerminalNode = await prepared.readEdge(record, 0); if (terminal.kind !== "terminal") assert.fail();
      assert.equal(terminal.header.reference.scope.nativeGeneration, null);
      const c: TerminalSourceContainer = terminal.header.container;
      if (slot === 0) { assert.equal(c.kind, "historical_event"); assert.equal(terminal.body, eventRaw); }
      else {
        if (c.kind !== "historical_fragment") assert.fail();
        assert.notEqual(terminal.body, parentRaw); assert.ok(terminal.body.length < parentRaw.length);
        assert.equal(createHash("sha256").update("om-historical-fragment-body-v1\0").update(terminal.body).digest("hex"), terminal.header.reference.source.contentDigest);
        assert.deepEqual(terminal.integrityManifest.slice(0, 3).map(v => v.id), [`historical-import:${c.descriptor.importId}`, c.plan.manifest.parent.source.entryId, terminal.header.reference.source.entryId]);
        assert.equal(c.plan.manifest.parent.origin.acceptance, "acceptance_unknown");
      }
      const sourcePolicy = createSessionHistoryPolicy({ ...input, scope: terminal.header.reference.scope });
      const binding: Parameters<typeof ownerTerminalManifest>[1] = { owner: prepared.pressure.identity.owner, window: prepared.pressure.identity.window, cut: prepared.pressure.identity.cut, parent: record.header.id, parentIntegrity: record.header.integrityDigest, slot: 0 };
      assert.deepEqual(ownerTerminalManifest(terminal.header, binding, sourcePolicy), terminal.integrityManifest);
      assert.notDeepEqual(ownerTerminalManifest(terminal.header, { ...binding, slot: 1 }, sourcePolicy), terminal.integrityManifest);
      const malformed = structuredClone(terminal.header); malformed.reference.scope.sessionId = "foreign";
      assert.throws(() => ownerTerminalManifest(malformed, binding, sourcePolicy));
    }
    assert.equal(terminalBodies, 3); assert.equal(snapshots, 1, "exact lookups never rehydrate the active view");
    assert.equal((await prepared.candidate.recorder.preflight([live.header.id])).status, "error", "inspection is not implicit full-read registration or opposite-kind support");
    assert.deepEqual(await readFile(scoped.databasePath), before);
    assert.deepEqual(await Promise.all([x.store.readCheckpoint(scoped), x.store.readOwnerReflectorProgress(owned), x.store.readInstalledObserverProgress(owned)]), checkpoints);
    // No new public actor, worker or session capability.
    assert.equal("readNode" in access, false); assert.equal("readEdge" in access.forScope(a.scope), false);
    const count = recordBodies + terminalBodies;
    await assert.rejects(prepared.readEdge({ ...liveRoot }, 0)); assert.equal(recordBodies + terminalBodies, count, "copied/forged parent handles convey no authority");
    const next = await prepareSessionOwnerMaintenance(input); if (next.status !== "prepared") assert.fail();
    const parent = await next.readNode("lineage-live-reflection"); assert.ok(parent);
    const count2 = recordBodies + terminalBodies; await assert.rejects(next.readEdge(parent, 99)); assert.equal(recordBodies + terminalBodies, count2);
    prepared.dispose(); next.dispose();
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private exact lineage: foreign/denied metadata, source-owner drift and stale placement refuse before protected bodies", async () => {
  const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
  try {
    const owned = await ownerSeed(x), config = maintenanceConfig(x);
    for (const mode of ["foreign_record", "denied_record", "foreign_terminal", "source_owner", "placement"] as const) {
      let armed = false, sourceSeen = false, bodies = 0;
      const runtime: RuntimeStore = { ...x.store,
        async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); },
        async readTerminalSourceBound(r) { bodies++; return x.store.readTerminalSourceBound(r); },
        async readOwnerRecordHeader(r) {
          const result = await x.store.readOwnerRecordHeader(r);
          if (armed && mode === "denied_record") return { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" };
          if (armed && mode === "foreign_record" && result.status === "ok" && result.result.header) return { ...result, result: { ...result.result, header: { ...result.result.header, owner: { ...result.result.header.owner, sessionId: "foreign" } } } };
          return result;
        },
        async readMemoryOwnerBinding(r) {
          const result = await x.store.readMemoryOwnerBinding(r);
          return armed && sourceSeen && mode === "source_owner" && result.status === "ok" ? { ...result, result: { ...result.result, activeWindow: "2" } } : result;
        },
        async readTerminalSourceHeader(r) {
          const sibling = owned.acceptedInput.messages[1].binding;
          const result = await x.store.readTerminalSourceHeader(armed && mode === "foreign_terminal" ? { ...r, reference: { ...r.reference, source: sibling.source, origin: { kind: "accepted", delivery: sibling } } } : r);
          sourceSeen = true; return result;
        } };
      const a = await x.attach(runtime, { config }); access = a.access;
      const input = maintenanceInput(x, a, config, "observation", runtime), prepared = await prepareSessionOwnerMaintenance({ ...input,
        async current() { const now = await input.current(); return armed && sourceSeen && mode === "placement" ? { ...now, storePath: "changed-placement" } : now; } });
      if (prepared.status !== "prepared") assert.fail();
      const node = await prepared.readNode("live-prior-0"); assert.ok(node);
      const before = await readFile(owned.databasePath), count = bodies; armed = true;
      await assert.rejects(mode === "foreign_record" || mode === "denied_record" ? prepared.readNode("live-prior-0") : prepared.readEdge(node, 0));
      assert.equal(bodies, count); assert.equal(access.signal.aborted, false);
      assert.deepEqual(await prepared.candidate.recorder.preflight([]), { wireVersion: 1, status: "error", code: "CLOSED" });
      assert.deepEqual(await readFile(owned.databasePath), before);
      prepared.dispose(); await access.dispose();
    }
  } finally { await access?.dispose(); await x.f.clean(); }
});

test("private owner maintenance: late constructor/read closure abandons issued recorders and withholds results", async () => {
  for (const phase of ["candidate", "read"] as const) {
    const x = await fixture(false, 2, true); let access: SessionAccess | undefined;
    try {
      await ownerSeed(x); const config = maintenanceConfig(x), entered = gate(), release = gate(); let holdRead = false, abandoned = 0;
      const runtime: RuntimeStore = { ...x.store, async readOwnerRecordBound(r) { const result = await x.store.readOwnerRecordBound(r); if (holdRead) { entered.release(); await release.promise; } return result; } };
      const a = await x.attach(runtime, { config }); access = a.access;
      const input = { ...maintenanceInput(x, a, config, "observation", runtime), loadCandidate: async () => ({ async prepareInstalledMaintenanceCandidate(r: Parameters<typeof orientationNative.prepareInstalledMaintenanceCandidate>[0]) {
        const c = await orientationNative.prepareInstalledMaintenanceCandidate(r); if (c.status !== "candidate") return c;
        const result = { ...c, recorder: { ...c.recorder, abandon() { abandoned++; c.recorder.abandon(); } } };
        if (phase === "candidate") { entered.release(); await release.promise; } return result;
      } }) };
      const before = await readFile(access.identity.databasePath);
      if (phase === "candidate") {
        const pending = prepareSessionOwnerMaintenance(input), rejected = assert.rejects(pending);
        await entered.promise; access.close(); release.release(); await rejected;
      } else {
        const prepared = await prepareSessionOwnerMaintenance(input); if (prepared.status !== "prepared") assert.fail();
        holdRead = true;
        const header = ok(await x.store.readOwnerActiveMemorySnapshot({ databasePath: access.identity.databasePath, scope: a.scope,
          owner: prepared.pressure.identity.owner, window: prepared.pressure.identity.window, upperRevision: prepared.pressure.identity.cut })).active[0].header;
        const pending = prepared.readKnown(header), rejected = assert.rejects(pending);
        await entered.promise; access.close(); release.release(); await rejected;
      }
      assert.equal(abandoned, 1); assert.deepEqual(await readFile(access.identity.databasePath), before);
    } finally { await access?.dispose(); await x.f.clean(); }
  }
});
