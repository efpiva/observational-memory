import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { CapturedOwnerMemoryInput, RenderOwnerCurrentMemoryResult, SelectOwnerMemoryOrientationResult } from "@efpiva/observational-memory/bridge";
import { createRuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { OwnerMaintenanceProposal } from "../../../core/src/owner-maintenance-wire.ts";
import { finalizeOwnerMaintenanceProposal } from "../../../core/src/owner-maintenance-finalization.ts";
import { captureInstalledMaintenance, validateInstalledMaintenance } from "../../../core/src/owner-maintenance-candidate.ts";
import type { BackfillSetup, HistoricalDescriptor, HistoricalEntry, HistoricalObserverInput, MemoryRecord, ObserverInput, OwnerReflectorPage, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import { renderOwnerCurrentMemory, selectOwnerMemoryOrientation } from "../../../core/src/owner-memory-view.ts";
import { descriptor, ownTurn } from "./capture-data.ts";
import { prepareInstalledHistoricalObserverUnit } from "./historical-observer-unit.ts";
import type { HistoricalObserverUnit } from "./historical-observer-unit.ts";
import { historicalSourceTimestamp } from "./historical-timestamp.ts";
import { selectInstalledHistoricalEntryFields, HISTORICAL_SELECTION_PROFILE } from "./source-prepare.ts";
const addon = process.env.OM_TEST_ADDON ?? fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url));
const native = loadNativeBinding(addon), raw = createRequire(import.meta.url)(addon) as { runtimeStoreCommand(s: string): Promise<string>; prepareMemoryView(s: string): Promise<string> };
const maxBytes = 2097152, sha = (s: string) => createHash("sha256").update(s).digest("hex");
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const setup: BackfillSetup = { setupId: "installed", profileId: "synthetic", configId: "config", sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: "5" };
function record(id: string, derivation: MemoryRecord["derivation"]): MemoryRecord { return { id, text: "synthetic checkpoint result", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", proposedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }, admittedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }, policyRevision: null, explanation: null }, derivation }; }
async function fixture(live = false, fragmented = false, invented?: readonly Record<string, unknown>[], optionalBindings = false) {
  const dir = mkdtempSync(join(tmpdir(), "om-installed-stage-")), databasePath = join(dir, "memory.sqlite"), store = native.runtimeStore;
  const locator = { hostNamespace: "synthetic", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
  const a = await store.acquire({ databasePath, locator, nativeGeneration: "generation" }); if (a.status !== "ok") assert.fail();
  const scope = a.scope, scoped = { databasePath, scope }, expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
  function capture(n: number) {
    const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!, storePath: "/synthetic/logical.sqlite", entryId: `user-${n}`, rawSeq: 10 + n * 2, effectiveParentId: n ? `end-${n - 1}` : "old-2", activeMessagePosition: 10 + n * 2 };
    const turn = ownTurn({ advancementKey: `turn-${n}`, admission: { ...anchor, logicalTurnId: `turn-${n}`, role: "user" }, terminal: { ...anchor, entryId: `end-${n}`, rawSeq: anchor.rawSeq + 1, activeMessagePosition: anchor.activeMessagePosition + 1, effectiveParentId: anchor.entryId }, sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: [{ role: "user", content: `synthetic accepted ${n}` }] });
    const target = descriptor(turn, scope.nativeStoreId);
    if (optionalBindings) {
      target.admission.anchor.idempotencyKey = `admission-${n}`; target.terminal.idempotencyKey = `terminal-${n}`;
      target.admission.anchor.sequence = (18446744073709551600n + BigInt(n) * 2n).toString();
      target.terminal.sequence = (18446744073709551601n + BigInt(n) * 2n).toString();
    }
    return { ...owned, setup, target, captureFormat: "delivered-messages-json-v1" as const, messagesJson: turn.messagesJson };
  }
  const first = capture(0), c = live ? ok(await store.captureTurnInstalledLive(first)) : ok(await store.captureTurnWithBackfill(first));
  let described: { databasePath: string; scope: typeof scope; expected: typeof expected; descriptor: HistoricalDescriptor } | null = null;
  if (!live) {
    assert.ok("setup" in c && c.setup.status === "bound"); if (!("setup" in c) || c.setup.status !== "bound") assert.fail(); const boundary = c.setup.boundary;
    const h = await store.acquire({ databasePath, locator, nativeGeneration: null }); if (h.status !== "ok") assert.fail();
    const entries = invented?.map(e => ({ rawJson: JSON.stringify(e), native: { entryId: e.id as string, parentEntryId: e.parentId as string | null, timestamp: historicalSourceTimestamp(e.timestamp) } })) ?? [
      { rawJson: '{"text":"too old"}', native: { entryId: "old-0", parentEntryId: null, timestamp: { kind: "unix_millis" as const, value: fragmented ? "10" : "1" } } },
      { rawJson: fragmented ? JSON.stringify({ text: "x".repeat(135000), context: "synthetic" }) : '{"text":"retained evidence"}', native: { entryId: "old-1", parentEntryId: "old-0", timestamp: { kind: "unix_millis" as const, value: "10" } } },
      { rawJson: '{"summary":"generated"}', native: { entryId: "old-2", parentEntryId: "old-1", timestamp: { kind: "unknown" as const } } },
    ];
    const d: HistoricalDescriptor = { scope: h.scope, importId: boundary.importId, sourceFormat: setup.sourceFormat, snapshotDigest: sha(entries.map(e => e.rawJson + "\n").join("")), expectedEventCount: String(entries.length), expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
    described = { databasePath, scope: h.scope, expected, descriptor: d };
    ok(await store.bindBackfillImport({ ...described, boundary, prefix: { endOrdinalExclusive: d.expectedEventCount, boundaryEntryId: "user-0", prefixEncodedBytes: d.expectedEncodedBytes }, originalRead: { retainedEventCount: String(entries.length + 1), retainedEncodedBytes: String(BigInt(d.expectedEncodedBytes) + 100n) } }));
    ok(await store.appendHistoricalEntries({ databasePath, scope: h.scope, descriptor: d, startOrdinal: "0", entries })); ok(await store.sealHistoricalImport({ databasePath, scope: h.scope, descriptor: d }));
  }
  async function historyInput(start: string, limit: number): Promise<HistoricalObserverInput> {
    assert.ok(described); const d = described;
    const progress = ok(await store.readInstalledHistoricalObserverProgress(d)); assert.equal(progress.cursor.stage, "observer");
    // Deliberately metadata first, separate explicit protected body read second.
    const hs = ok(await store.readHistoricalSourceHeaders({ databasePath, scope: d.scope, descriptor: d.descriptor, startOrdinal: start, limit, maxBytes }));
    const bodies = ok(await store.readHistoricalEntriesBound({ databasePath, scope: d.scope, descriptor: d.descriptor, headers: hs.headers, maxBytes }));
    return { descriptor: d.descriptor, expectedStageRevision: progress.revision, startOrdinal: start, endOrdinal: bodies.nextOrdinal, entries: bodies.entries, limit, maxBytes };
  }
  async function ready(): Promise<ObserverInput> { const v = ok(await store.prepareInstalledObserver({ ...owned, maxBytes })); assert.equal(v.status, "ready"); if (v.status !== "ready") assert.fail(); return v.input; }
  async function page(): Promise<OwnerReflectorPage> { return ok(await store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes })); }
  const historicalOwned = { databasePath, scope: described?.scope ?? scope, expected };
  return { dir, databasePath, store, scoped, scope, owned, expected, capture, described, historicalOwned, historyInput, ready, page, clean() { rmSync(dir, { recursive: true, force: true }); } };
}

// Staged source witness: run only against the parent's final matched addon,
// after the owner-index and worker-pair capability gate is advanced together.
test("actual addon: owner vector index binds mixed-source fixed cuts without moving source progress", async () => {
  const f = await fixture();
  try {
    const historical = await f.historyInput("0", 3);
    ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "index-history", input: historical,
      dispositions: [{ ordinal: "0", disposition: { kind: "excluded", reason: "before_lookback" } }, { ordinal: "1", disposition: { kind: "examined" } }, { ordinal: "2", disposition: { kind: "excluded", reason: "generated_summary" } }],
      records: [record("index-history", { kind: "observation", sources: [historical.entries[1].source] })] }));
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "index-history-examined", input: await f.page(), records: [] }));
    const accepted = await f.ready();
    ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "index-live", input: accepted,
      records: [record("index-live", { kind: "observation", sources: [accepted.messages[0].binding.source] })] }));
    const lookup = { ...f.historicalOwned, after: null, upperRevision: null, limit: 1, maxBytes };
    const first = ok(await f.store.readOwnerRecordHeaders(lookup));
    assert.deepEqual(first.binding, f.expected); assert.equal(first.hasMore, true);
    assert.equal(first.headers[0].id, "index-history");
    // New suffix growth does not alter a captured prefix's finite cut, and a
    // stateless exact-header anchor may continue through a fresh runtime handle.
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "index-suffix", input: await f.page(),
      records: [record("index-suffix", { kind: "reflection", observationIds: ["index-live"] })] }));
    const reopened = loadNativeBinding(addon).runtimeStore;
    const rest = ok(await reopened.readOwnerRecordHeaders({ ...lookup, after: first.headers[0], upperRevision: first.upperRevision }));
    assert.equal(rest.upperRevision, first.upperRevision); assert.equal(rest.hasMore, false);
    assert.deepEqual(rest.headers.map(h => h.id), ["index-live"]);
    const headers = [...first.headers, ...rest.headers];
    assert.equal(headers[0].lineage[0].kind, "terminal"); assert.equal(headers[1].lineage[0].kind, "terminal");
    if (headers[0].lineage[0].kind !== "terminal" || headers[1].lineage[0].kind !== "terminal") assert.fail();
    assert.equal(headers[0].lineage[0].reference.scope.nativeGeneration, null);
    assert.equal(headers[1].lineage[0].reference.scope.nativeGeneration, "generation");
    assert.deepEqual(headers[0].owner, headers[1].owner); assert.equal("nativeGeneration" in headers[0].owner, false);
    const state = () => Promise.all([f.store.readCheckpoint(f.scoped), f.store.readCheckpoint({ ...f.scoped, scope: f.described!.scope }), f.store.readInstalledHistoricalObserverProgress(f.described!), f.store.readInstalledObserverProgress(f.owned), f.store.readOwnerReflectorProgress(f.owned)]);
    const before = await state();
    const snapshotRequest = { ...f.scoped, owner: f.expected.owner, window: f.expected.activeWindow, upperRevision: null };
    const snapshot = ok(await f.store.readOwnerActiveMemorySnapshot(snapshotRequest));
    const space = { formatVersion: 1 as const, protocol: "openai-compatible" as const, provider: "synthetic", model: "test", profileVersion: "test", dimensions: 2, endpointDigest: `om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`, textRecipe: "raw-text-json-string-v1" as const };
    const inputDigest = `om-embedding-input-v1-sha256:${"b".repeat(64)}`;
    const items = headers.map(header => ({ header, inputDigest, values: [1, 0] }));
    const written = ok(await reopened.putOwnerVectors({ ...f.owned, space, items }));
    assert.deepEqual(written.binding, f.expected); assert.equal(written.inserted, 2); assert.equal(written.existing, 0);
    assert.equal(written.revision, (BigInt(snapshot.cut) + 1n).toString());
    const request = { ...f.historicalOwned, space, candidateHeaders: headers, upperRevision: first.upperRevision, maxBytes };
    const missing = ok(await reopened.readOwnerVectorMetadata(request));
    assert.ok(missing.entries.every(e => e.metadata === null));
    const oldRank = ok(await reopened.rankOwnerVectors({ ...request, queryValues: [1, 0], limit: 2 }));
    assert.deepEqual(oldRank.hits, []); assert.deepEqual(oldRank.missingIds, headers.map(h => h.id));
    const present = ok(await reopened.readOwnerVectorMetadata({ ...request, upperRevision: written.revision }));
    assert.ok(present.entries.every(e => e.metadata !== null));
    const ranked = ok(await reopened.rankOwnerVectors({ ...request, candidateHeaders: [...headers].reverse(), upperRevision: written.revision, queryValues: [1, 0], limit: 2 }));
    assert.deepEqual(ranked.hits.map(h => h.header.id), headers.map(h => h.id));
    assert.ok(ranked.hits.every(h => h.score === 1)); assert.deepEqual(ranked.missingIds, []);
    assert.ok(!JSON.stringify(ranked).includes('"values"'));
    assert.deepEqual(ok(await reopened.putOwnerVectors({ ...f.owned, space, items: items.map(i => ({ ...i, values: [0, 1] })) })), { ...written, inserted: 0, existing: 2 });
    assert.deepEqual(await reopened.putOwnerVectors({ ...f.owned, space, items: [{ ...items[0], inputDigest: `om-embedding-input-v1-sha256:${"c".repeat(64)}` }] }), { wireVersion: 3, status: "error", code: "VECTOR_BINDING_CONFLICT" });
    assert.deepEqual(await reopened.putOwnerVectors({ ...f.historicalOwned, space, items }), { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" });
    const stale = { ...f.expected, activeWindow: "2" };
    assert.deepEqual(await reopened.readOwnerVectorMetadata({ ...request, expected: stale }), { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" });
    assert.deepEqual(await reopened.putOwnerVectors({ ...f.owned, expected: stale, space, items }), { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" });
    // Native bypass independently refuses a foreign expected owner, rather than
    // relying on the facade's lexical owner/source association checks.
    const foreign = { ...f.expected, owner: { ...f.expected.owner, sessionId: "foreign" } };
    assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath,
      command: { operation: "read_owner_record_headers", scope: f.scope, expected: foreign, after: null, upperRevision: null, limit: 1, maxBytes } }))).code, "READ_BINDING_MISMATCH");
    assert.deepEqual(await state(), before);
    const after = ok(await f.store.readOwnerActiveMemorySnapshot(snapshotRequest));
    assert.equal(after.cut, written.revision); assert.equal(after.viewVersion, snapshot.viewVersion); assert.deepEqual(after.active, snapshot.active);
  } finally { f.clean(); }
});

test("ordered delivery: exact metadata selection and bound hydration share both startup modes", async () => {
  for (const live of [false, true]) {
    const f = await fixture(live, false, undefined, true);
    const save = (n: number) => { const c = f.capture(n); return f.store.capture({ ...f.scoped, target: c.target, captureFormat: c.captureFormat, messagesJson: c.messagesJson }); };
    try {
      if (!live) {
        assert.deepEqual(ok(await f.store.selectInstalledObserver(f.owned)), { status: "pending_history" });
        const input = await f.historyInput("0", 3);
        ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "selection-history", input,
          dispositions: [{ ordinal: "0", disposition: { kind: "excluded", reason: "before_lookback" } }, { ordinal: "1", disposition: { kind: "examined" } }, { ordinal: "2", disposition: { kind: "excluded", reason: "generated_summary" } }],
          records: [record("selection-history", { kind: "observation", sources: [input.entries[1].source] })] }));
        assert.deepEqual(ok(await f.store.selectInstalledObserver(f.owned)), { status: "pending_reflector" });
        ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "selection-reflection", input: await f.page(), records: [] }));
      }
      const selected = ok(await f.store.selectInstalledObserver(f.owned)); assert.equal(selected.status, "ready"); if (selected.status !== "ready") assert.fail();
      const binding = selected.binding, before = readFileSync(f.databasePath), plain = await f.ready();
      assert.deepEqual(ok(await f.store.prepareInstalledObserverBound({ ...f.scoped, binding, maxBytes })), plain);
      assert.equal(binding.scope.nativeGeneration, "generation"); assert.equal(binding.target.admission.anchor.idempotencyKey, "admission-0");
      assert.equal(binding.target.admission.anchor.sequence, "18446744073709551600"); assert.equal(binding.target.terminal.idempotencyKey, "terminal-0");
      assert.ok(Object.isFrozen(binding.target.admission.anchor));
      assert.deepEqual(readFileSync(f.databasePath), before);
      ok(await save(2)); // benign C arrival cannot stale A
      const reopened = loadNativeBinding(addon).runtimeStore;
      assert.deepEqual(ok(await reopened.selectInstalledObserver(f.owned)), selected);
      assert.deepEqual(ok(await reopened.prepareInstalledObserverBound({ ...f.scoped, binding, maxBytes })), plain);
      const forged = structuredClone(binding); forged.target.terminal.idempotencyKey = "altered-optional";
      assert.equal((await reopened.prepareInstalledObserverBound({ ...f.scoped, binding: forged, maxBytes })).status, "error");
      const wire = { wireVersion: 3, databasePath: f.databasePath, command: { operation: "prepare_installed_observer_bound", scope: f.scope, binding, maxBytes } };
      for (const change of [(w: any) => { delete w.command.binding.target.terminal.idempotencyKey; }, (w: any) => { w.command.binding.capturedRevision = 1; }, (w: any) => { w.command.binding.authorized = true; }, (w: any) => { w.command.binding.target.deliveredMessagesDigest.scheme = "sha256"; }]) {
        const w = structuredClone(wire); change(w); assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(w))).code, "INVALID_REQUEST");
      }
      ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "selection-A", input: plain, records: [] }));
      assert.equal((await reopened.prepareInstalledObserverBound({ ...f.scoped, binding, maxBytes })).status, "error");
      assert.deepEqual(ok(await reopened.selectInstalledObserver(f.owned)), { status: "unsupported_pending_delivery" });
      ok(await save(1));
      for (const id of ["turn-1", "turn-2"]) {
        const next = ok(await reopened.selectInstalledObserver(f.owned)); if (next.status !== "ready") assert.fail();
        const input = ok(await reopened.prepareInstalledObserverBound({ ...f.scoped, binding: next.binding, maxBytes }));
        assert.equal(input.target.advancementId, id);
        ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: id, input, records: [] }));
      }
      assert.deepEqual(ok(await reopened.selectInstalledObserver(f.owned)), { status: "drained" });
    } finally { f.clean(); }
  }
});

test("ordered delivery: validated facade rejects spliced replies and owns the selection before awaits", async () => {
  const f = await fixture(true);
  try {
    const selected = ok(await f.store.selectInstalledObserver(f.owned)); if (selected.status !== "ready") assert.fail();
    const binding = selected.binding, input = await f.ready(), request = { ...f.scoped, binding, maxBytes };
    const selectionReply = { wireVersion: 3, status: "ok", operation: "select_installed_observer", scope: f.scope, result: selected };
    for (const change of [(r: any) => { r.result.binding.scope.lineageId = "foreign"; }, (r: any) => { r.result.binding.owner.activeWindow = "2"; }, (r: any) => { r.result.binding.target.terminal.nativeGeneration = null; }, (r: any) => { delete r.result.binding.target.admission.anchor.idempotencyKey; }, (r: any) => { r.result.binding.capturedRevision = 1; }, (r: any) => { r.result.messages = []; }, (r: any) => { r.result.status = "empty"; }]) {
      const r = structuredClone(selectionReply); change(r);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).selectInstalledObserver(f.owned), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
    }
    const reply = { wireVersion: 3, status: "ok", operation: "prepare_installed_observer_bound", scope: f.scope, result: input };
    for (const change of [(r: any) => { r.result.target.terminal.idempotencyKey = "foreign"; }, (r: any) => { r.result.afterRevision = "2"; r.result.expectedStageRevision = "1"; }, (r: any) => { r.result.capturedRevision = "99"; }, (r: any) => { r.result.messages[0].rawJson = "{}"; }, (r: any) => { r.result.maxBytes--; }, (r: any) => { r.result.target.deliveredMessagesDigest.value = "0".repeat(64); }, (r: any) => { r.result.target.deliveredMessagesDigest.scheme = "sha256"; }]) {
      const r = structuredClone(reply); change(r);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).prepareInstalledObserverBound(request), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
    }
    const mutable = structuredClone(request), pending = createRuntimeStore(async () => { await Promise.resolve(); return JSON.stringify(reply); }).prepareInstalledObserverBound(mutable);
    mutable.binding.target.terminal.idempotencyKey = "late"; (mutable.binding as { afterRevision: string }).afterRevision = "123"; mutable.maxBytes = 1;
    assert.deepEqual(ok(await pending), input);
    let effects = 0;
    const bad = { ...request, binding: { ...binding, expectedStageRevision: 0 } };
    assert.deepEqual(await createRuntimeStore(() => { effects++; return ""; }).prepareInstalledObserverBound(bad as any), { wireVersion: 3, status: "error", code: "INVALID_REQUEST" }); assert.equal(effects, 0);
  } finally { f.clean(); }
});

test("actual addon: installed sealed history through shared Reflector then boundary, nonempty reflection and reopen", async () => {
  const f = await fixture(false, false, [messageEvent("old-0",null,"old",1), messageEvent("old-1","old-0","old too",1), messageEvent("evidence","old-1","retained",10), { type:"compaction", id:"old-2", parentId:"evidence", summary:"generated" }]);
  try {
    assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "pending_history" });
    const input = await f.historyInput("0", 4), history = record("history-observation", { kind: "observation", sources: [input.entries[2].source] });
    const dispositions = [{ ordinal: "0", disposition: { kind: "excluded" as const, reason: "before_lookback" as const } }, { ordinal: "1", disposition: { kind: "excluded" as const, reason: "before_lookback" as const } }, { ordinal: "2", disposition: { kind: "examined" as const } }, { ordinal: "3", disposition: { kind: "excluded" as const, reason: "generated_summary" as const } }];
    const req = { ...f.historicalOwned, batchId: "history", input, dispositions, records: [history] };
    assert.equal(ok(await f.store.commitInstalledHistoricalObserver(req)).stageRevision, "1");
    assert.deepEqual(ok(await f.store.readInstalledHistoricalDispositions({ ...f.described!, startOrdinal: "0", limit: 16 })), dispositions);
    assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "pending_reflector" });
    const p = await f.page(); assert.equal(p.headers.length, 1); assert.equal(p.sourceCut!.observerRevision, "1"); assert.equal(p.headers[0].lineage[0].kind, "terminal");
    const bound = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: p.headers[0], upperRevision: p.upperGraphRevision, maxBytes })); assert.deepEqual(bound!.record, history);
    const reflection = record("reflection", { kind: "reflection", observationIds: [history.id] });
    const rp = { ...f.scoped, batchId: "reflect-history", input: p, records: [reflection] };
    const reflected = ok(await f.store.commitOwnerReflector(rp)); assert.equal(reflected.reflectorRevision, "1"); assert.equal(reflected.graphRevision, "2");
    assert.deepEqual(ok(await loadNativeBinding(addon).runtimeStore.commitOwnerReflector(rp)), reflected);
    const live = await f.ready(), obs = record("boundary-observation", { kind: "observation", sources: [live.messages[0].binding.source] });
    const committed = ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "boundary", input: live, records: [obs] }));
    assert.equal(committed.stageRevision, "1"); assert.equal(committed.cursor.stage, "observer");
    // Metadata first, then separately bound bodies for exactly this complete cut.
    const request = { ...f.scoped, owner: f.expected.owner, window: f.expected.activeWindow, upperRevision: null };
    const snapshot = ok(await f.store.readOwnerActiveMemorySnapshot(request));
    assert.deepEqual(snapshot.active.map(p => p.header.id), [history.id, reflection.id, obs.id]);
    const earlier = ok(await f.store.readOwnerActiveMemorySnapshot({ ...request, upperRevision: "2" }));
    assert.deepEqual(earlier.active.map(p => p.header.id), [history.id, reflection.id]);
    assert.deepEqual(ok(await f.store.readOwnerActiveMemorySnapshot({ ...request, scope: f.described!.scope })), snapshot, "locator source is independent of the owner graph");
    const bodies = await Promise.all(snapshot.active.map(async p => { const b = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header:p.header, upperRevision:snapshot.cut, maxBytes })); assert.ok(b); return b; }));
    const captured = { snapshot, bodies }, rendered = await native.renderOwnerCurrentMemory(captured);
    assert.equal(rendered.status,"owner_rendered",JSON.stringify(rendered)); if (rendered.status !== "owner_rendered") assert.fail();
    assert.deepEqual(rendered.result.selectedIds,[history.id,obs.id,reflection.id]);
    assert.ok(rendered.result.text.includes('"UnixMillis":9223372036854775807'));
    assert.ok(rendered.result.text.indexOf(history.id) < rendered.result.text.indexOf(obs.id));
    assert.equal(snapshot.active[0].bounds.end.item,"2"); assert.equal(snapshot.active[2].bounds.end.item,"1");
    assert.equal(snapshot.active[0].bounds.end.segment,"history"); assert.equal(snapshot.active[2].bounds.end.segment,"accepted");
    assert.equal(snapshot.active[0].bounds.end.fragment,null);
    const selected = await native.selectOwnerMemoryOrientation({ ...captured, maxRecords:1, maxTextBytes:65536 });
    assert.equal(selected.status,"owner_orientation",JSON.stringify(selected)); if (selected.status !== "owner_orientation") assert.fail();
    assert.deepEqual(selected.result.selected.map(p=>p.header.id),[obs.id]);
    assert.deepEqual(selected.result.totalCounts,{ observations:2, reflections:1 });
    assert.deepEqual(selected.result.omittedCounts,{ observations:1, reflections:1 });
    assert.ok(Object.isFrozen(snapshot.active[0].bounds.end)); assert.ok(Object.isFrozen(rendered.result.selectedIds));
    await ownerViewRefusals(f, captured, rendered, selected);
    const q = await f.page(); assert.equal(q.headers.length, 1); assert.equal(q.headers[0].createdRevision, "3"); assert.equal(q.headers[0].owner.sessionId, p.headers[0].owner.sessionId);
    const body = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: q.headers[0], upperRevision: q.upperGraphRevision, maxBytes })); assert.deepEqual(body!.record, obs);
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "reflect-live", input: q, records: [] }));
    const reopened = loadNativeBinding(addon).runtimeStore;
    assert.deepEqual(ok(await reopened.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "drained" });
    assert.equal(ok(await reopened.prepareOwnerReflector({ ...f.owned, limit: 64, maxBytes })).headers.length, 0);
    assert.equal(ok(await reopened.readOwnerReflectorProgress(f.owned)).revision, "2"); assert.equal(ok(await reopened.readInstalledObserverProgress(f.owned)).revision, "1");
    assert.deepEqual(ok(await reopened.commitInstalledHistoricalObserver(req)), { stageRevision: "1", cursor: { stage: "observer", nextOrdinal: "4", fragment: null }, recordIds: [history.id] });
    // Selecting a retained window is not a request for the active binding.
    assert.equal((await f.store.resetLocator({ databasePath:f.databasePath,locator:{ hostNamespace:f.scope.hostNamespace,agentId:f.scope.agentId,nativeStoreId:f.scope.nativeStoreId,sessionKey:f.scope.sessionKey,sessionId:f.scope.sessionId } })).status,"ok");
    assert.deepEqual(ok(await f.store.readOwnerActiveMemorySnapshot({ ...request,upperRevision:snapshot.cut })),snapshot);
    assert.equal(ok(await f.store.readMemoryOwnerBinding(f.scoped)).activeWindow,"2");
  } finally { f.clean(); }
});

test("actual addon: true live-only A,C,B uses one ordinal and saved provenance, rejects spliced input and retains old receipts", async () => {
  const f = await fixture(true);
  try {
    ok(await f.store.captureTurnInstalledLive(f.capture(2)));
    const saved: { input: ObserverInput; batchId: string; records: readonly MemoryRecord[] }[] = [];
    for (const [ordinal, provenance] of [["1", "1"], ["2", "4"], ["3", "2"]]) {
      if (ordinal === "2") {
        assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "unsupported_pending_delivery" });
        ok(await f.store.captureTurnInstalledLive(f.capture(1)));
      }
      const input = await f.ready(); assert.equal(input.messages[0].position.item, ordinal); assert.equal(input.capturedRevision, provenance);
      if (ordinal === "3") assert.ok(BigInt(input.capturedRevision) < BigInt(input.afterRevision));
      const request = { input, batchId: `live-${ordinal}`, records: [record(`obs-${ordinal}`, { kind: "observation", sources: [input.messages[0].binding.source] })] }; saved.push(request);
      const bytes = readFileSync(f.databasePath);
      const spliced = structuredClone(input); (spliced.messages[0].position as { item: string }).item = input.capturedRevision;
      if (ordinal !== "1") assert.equal((await f.store.commitInstalledObserver({ ...f.owned, ...request, input: spliced })).status, "error");
      assert.deepEqual(readFileSync(f.databasePath), bytes);
      ok(await f.store.commitInstalledObserver({ ...f.owned, ...request }));
      const cp = ok(await f.store.readCheckpoint(f.scoped)); if (ordinal === "2") assert.equal(cp.current, "1"); if (ordinal === "3") assert.equal(cp.current, "4");
    }
    assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "drained" });
    const p = await f.page(); assert.equal(p.sourceCut, null); assert.equal(p.headers.length, 3);
    for (const h of p.headers) assert.ok(ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: h, upperRevision: p.upperGraphRevision, maxBytes })));
    const before = readFileSync(f.databasePath);
    for (const change of [(p: any) => { p.upperGraphRevision = "0"; }, (p: any) => { p.headers.reverse(); }, (p: any) => { p.headers[0].id = "injected"; }, (p: any) => { p.expectedRevision = "1"; p.after = { revision: "1", ordinal: "0" }; }, (p: any) => { p.binding.owner.sessionId = "foreign"; }]) {
      const input = structuredClone(p); change(input); assert.equal((await f.store.commitOwnerReflector({ ...f.scoped, batchId: "bad", input, records: [] })).status, "error");
    }
    // Native bypass of TS must independently rederive, not trust page claims.
    for (const change of [(p: any) => { p.headers.pop(); }, (p: any) => { p.frontier.kind = "page_limit"; }, (p: any) => { delete p.sourceCut; }, (p: any) => { p.expectedRevision = 0; }]) {
      const input = structuredClone(p); change(input); const r = JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: { operation: "commit_owner_reflector", scope: f.scope, batchId: "bad-native", input, records: [] } }))); assert.equal(r.status, "error");
    }
    assert.deepEqual(readFileSync(f.databasePath), before);
    const committed = ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "all-live", input: p, records: [] })); assert.equal(committed.reflectorRevision, "1");
    const reopened = loadNativeBinding(addon).runtimeStore;
    for (const r of saved) ok(await reopened.commitInstalledObserver({ ...f.owned, ...r }));
    assert.equal(ok(await reopened.prepareOwnerReflector({ ...f.owned, limit: 64, maxBytes })).headers.length, 0);
  } finally { f.clean(); }
});

test("actual addon: fragment completion cannot promote an old blocked Reflector cut", async () => {
  const f = await fixture(false, true);
  try {
    const first = await f.historyInput("0", 1);
    ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "old", input: first, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [record("prefix", { kind: "observation", sources: [first.entries[0].source] })] }));
    const input = await f.historyInput("1", 1), entry: HistoricalEntry = input.entries[0];
    const pure = { scope: f.described!.scope, descriptor: input.descriptor, entry, selection: { sourceId: entry.source.entryId, capturedJson: entry.rawJson, objectPaths: [[]], valuePaths: [["text"], ["context"]], excludedPaths: [] }, selectionProfile: "openclaw-2026.11.5/historical-event-v1" as const, contextPaths: [["context"]] };
    const planned = await native.planHistoricalFragments(pure); assert.equal(planned.status, "ok"); if (planned.status !== "ok") assert.fail(); const plan = planned.result; assert.ok(plan.fragments.length > 1);
    const fragment = (i: number) => ({ ...f.historicalOwned, batchId: `fragment-${i}`, input: { descriptor: input.descriptor, expectedStageRevision: String(i + 1), entry, plan, fragmentIndex: String(i) }, records: [record(`fragment-${i}`, { kind: "observation", sources: [{ ...entry.source, entryId: plan.fragments[i].fragmentId, contentDigest: plan.fragments[i].bodyDigest }] })] });
    ok(await f.store.commitInstalledHistoricalObserverFragment(fragment(0)));
    const fs = ok(await f.store.readOwnerActiveMemorySnapshot({ ...f.scoped, owner:f.expected.owner, window:f.expected.activeWindow, upperRevision:null }));
    assert.equal(fs.active[0].bounds.start.item,"0"); assert.equal(fs.active[0].bounds.start.fragment,null);
    assert.equal(fs.active[1].bounds.start.item,"1"); assert.equal(fs.active[1].bounds.start.fragment,"0");
    const fb = await Promise.all(fs.active.map(async p => { const b = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header:p.header, upperRevision:fs.cut, maxBytes })); assert.ok(b); return b; }));
    assert.equal((await native.renderOwnerCurrentMemory({ snapshot:fs, bodies:fb })).status,"owner_rendered");
    assert.equal((await native.selectOwnerMemoryOrientation({ snapshot:fs, bodies:fb, maxRecords:2, maxTextBytes:65536 })).status,"owner_orientation");
    const blocked = await f.page(); assert.equal(blocked.headers.length, 1); assert.equal(blocked.frontier.kind, "blocked"); assert.equal(blocked.sourceCut!.observerRevision, "2");
    for (let i = 1; i < plan.fragments.length; i++) ok(await f.store.commitInstalledHistoricalObserverFragment(fragment(i)));
    const bytes = readFileSync(f.databasePath);
    const promoted = await f.page();
    const spliced = { ...blocked, headers: promoted.headers, frontier: promoted.frontier };
    const rejected = JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 3, databasePath: f.databasePath, command: { operation: "commit_owner_reflector", scope: f.scope, batchId: "promote", input: spliced, records: [] } })));
    assert.equal(rejected.status, "error"); assert.deepEqual(readFileSync(f.databasePath), bytes);
    const retained = ok(await loadNativeBinding(addon).runtimeStore.commitOwnerReflector({ ...f.scoped, batchId: "blocked-prefix", input: blocked, records: [] }));
    assert.deepEqual(retained.after, { revision: blocked.headers[0].createdRevision, ordinal: blocked.headers[0].appendOrdinal });
    const fresh = await f.page(); assert.equal(fresh.headers.length, plan.fragments.length); assert.equal(fresh.frontier.kind, "end_of_cut");
    assert.equal(fresh.headers[0].lineage[0].kind, "terminal"); const edge = fresh.headers[0].lineage[0]; if (edge.kind !== "terminal") assert.fail(); assert.equal(edge.reference.origin.kind, "historical_fragment");
    const bound = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: fresh.headers[0], upperRevision: fresh.upperGraphRevision, maxBytes })); assert.equal(bound!.record.id, "fragment-0");
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "fragments", input: fresh, records: [] }));
    assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "pending_history" });
    const last = await f.historyInput("2", 1); ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "summary", input: last, dispositions: [{ ordinal: "2", disposition: { kind: "excluded", reason: "generated_summary" } }], records: [] }));
    assert.equal((await f.ready()).target.advancementId, "turn-0");
  } finally { f.clean(); }
});

test("installed stage wire: request-bound metadata rejects malformed replies without native effects", async () => {
  const f = await fixture(true);
  try {
    const reorderedScope = Object.fromEntries(Object.entries(f.scope).reverse()) as unknown as typeof f.scope;
    const reorderedOwner = Object.fromEntries(Object.entries(f.expected.owner).reverse()) as unknown as typeof f.expected.owner;
    const reversed = { ...f.owned, scope: reorderedScope, expected: { ...f.expected, owner: reorderedOwner } };
    const prepared = ok(await f.store.prepareInstalledObserver({ ...reversed, maxBytes })); assert.equal(prepared.status, "ready");
    const i = await f.ready(); ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "first", input: i, records: [record("observation", { kind: "observation", sources: [i.messages[0].binding.source] })] }));
    const p = await f.page();
    assert.deepEqual(ok(await f.store.prepareOwnerReflector({ ...reversed, limit: 64, maxBytes })), p);
    const body = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: p.headers[0], upperRevision: p.upperGraphRevision, maxBytes })); assert.ok(body);
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_owner_record_bound", scope: f.scope, result: body })).readOwnerRecordBound({ ...f.scoped, header: p.headers[0], upperRevision: p.upperGraphRevision, maxBytes: 1 }), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
    const carrier = { wireVersion: 3, databasePath: f.databasePath, command: { operation: "prepare_owner_reflector", scope: f.scope, expected: f.expected, limit: 64, maxBytes, authorized: true } };
    assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(carrier))).code, "INVALID_REQUEST");
    const valid = { wireVersion: 3, status: "ok", operation: "prepare_owner_reflector", scope: f.scope, result: p };
    for (const change of [(r: any) => { r.result.sourceCut = { observerRevision: "1" }; }, (r: any) => { r.result.headers[0].createdRevision = 1; }, (r: any) => { r.result.headers[0].lineage[0].reference.scope.nativeGeneration = null; }, (r: any) => { r.result.maxBytes--; }, (r: any) => { r.result.frontier = { kind: "end_of_cut", at: null }; }]) {
      const r = structuredClone(valid); change(r); assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).prepareOwnerReflector({ ...f.owned, limit: 64, maxBytes }), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
    }
    const request = { ...f.owned, maxBytes };
    const reply = { wireVersion: 3, status: "ok", operation: "prepare_installed_observer", scope: f.scope, result: { status: "ready", input: i } };
    for (const change of [(r: any) => { r.result.input.messages[0].position.item = "2"; }, (r: any) => { r.result.input.messages[0].binding.origin.messageIndex = "1"; }, (r: any) => { r.result.input.target.advancementId = "foreign"; }, (r: any) => { r.result.input.capturedRevision = 1; }]) { const r = structuredClone(reply); change(r); assert.equal((await createRuntimeStore(() => JSON.stringify(r)).prepareInstalledObserver(request)).status, "error"); }
  } finally { f.clean(); }
});

async function ownerViewRefusals(f: Awaited<ReturnType<typeof fixture>>, captured: CapturedOwnerMemoryInput, rendered: RenderOwnerCurrentMemoryResult, selected: SelectOwnerMemoryOrientationResult) {
  const refuse = (code: string) => ({ wireVersion:1, status:"error", code });
  const original = readFileSync(f.databasePath);
  const request = { ...f.scoped, owner:f.expected.owner, window:captured.snapshot.window, upperRevision:captured.snapshot.cut };
  const valid = { wireVersion:3, status:"ok", operation:"read_owner_active_memory_snapshot", scope:f.scope, result:captured.snapshot };
  for (const change of [(r:any)=>{r.result.owner.sessionId="foreign";},(r:any)=>{r.result.window="2";},(r:any)=>{r.result.cut="2";},(r:any)=>{r.result.active[0].bounds.end.item="3";},(r:any)=>{r.result.active.reverse();},(r:any)=>{r.result.active.push(r.result.active[0]);},(r:any)=>{r.result.active[0].header.lineage[0].reference.source.contentDigest="0".repeat(64);},(r:any)=>{r.result.extra=true;}]) {
    const reply = structuredClone(valid); change(reply);
    assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(reply)).readOwnerActiveMemorySnapshot(request),{ wireVersion:3,status:"error",code:"INVALID_REPLY" });
  }
  assert.deepEqual(await createRuntimeStore(()=>JSON.stringify(valid).replace('"cut":"3"','"cut":"2","cut":"3"')).readOwnerActiveMemorySnapshot(request),{ wireVersion:3,status:"error",code:"INVALID_REPLY" });
  for (const bad of [{ ...request, owner:{ ...request.owner, sessionId:"foreign" } },{ ...request, window:"0" },{ ...request, upperRevision:"9223372036854775808" },{ ...request, owner:{ ...request.owner, nativeGeneration:null } }]) assert.deepEqual(await f.store.readOwnerActiveMemorySnapshot(bad),{ wireVersion:3,status:"error",code:"INVALID_REQUEST" });
  const runtimeWire = { wireVersion:3,databasePath:f.databasePath,command:{ operation:"read_owner_active_memory_snapshot",scope:f.scope,owner:request.owner,window:request.window,upperRevision:null } };
  for (const change of [(w:any)=>{w.command.owner.sessionId="foreign";},(w:any)=>{w.command.window="0";},(w:any)=>{w.command.upperRevision="9223372036854775808";},(w:any)=>{delete w.command.upperRevision;},(w:any)=>{w.command.owner.nativeGeneration=null;}]) { const wire = structuredClone(runtimeWire); change(wire); assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire))).status,"error"); }
  const saved = structuredClone(request), pending = createRuntimeStore(async()=>{ await Promise.resolve(); return JSON.stringify(valid); }).readOwnerActiveMemorySnapshot(saved);
  saved.owner.sessionId="changed"; saved.window="9"; saved.upperRevision="0"; assert.equal((await pending).status,"ok");
  for (const change of [(c:any)=>{c.bodies.pop();},(c:any)=>{c.bodies[1]=c.bodies[0];},(c:any)=>{c.snapshot.owner.sessionId="foreign";},(c:any)=>{c.bodies[0].record.text="changed body";},(c:any)=>{c.bodies[0].record.derivation.sources[0].contentDigest="0".repeat(64);},(c:any)=>{c.snapshot.active[0].bounds.end.fragment="0";},(c:any)=>{c.bodies[0].header.integrityDigest="0".repeat(64);}]) {
    const c = structuredClone(captured); change(c);
    assert.deepEqual(await native.renderOwnerCurrentMemory(c),refuse("INVALID_REQUEST"));
    assert.deepEqual(await native.selectOwnerMemoryOrientation({ ...c,maxRecords:0,maxTextBytes:0 }),refuse("INVALID_REQUEST"));
    assert.equal(JSON.parse(await raw.prepareMemoryView(JSON.stringify({ wireVersion:1,operation:"owner_render",...c }))).status,"error");
  }
  if (rendered.status !== "owner_rendered" || selected.status !== "owner_orientation") assert.fail();
  for (const change of [(r:any)=>{r.result.identity.cut="2";},(r:any)=>{r.result.identity.snapshotDigest="0".repeat(64);},(r:any)=>{r.result.identity.owner.sessionId="foreign";},(r:any)=>{r.result.rendererVersion="om-memory-jsonl-v1";},(r:any)=>{r.result.estimatorVersion="other";},(r:any)=>{r.result.selectedIds.reverse();},(r:any)=>{r.result.emittedBytes++;},(r:any)=>{r.result.estimatedTokens++;},(r:any)=>{r.result.text=r.result.text.replace("synthetic checkpoint result","changed row"); r.result.textSha256=sha(r.result.text); r.result.emittedBytes=Buffer.byteLength(r.result.text); r.result.estimatedTokens=Math.ceil(r.result.emittedBytes/4);},(r:any)=>{r.result.text="x".repeat(8*1024*1024+1);},(r:any)=>{r.result.extra=true;}]) {
    const reply: unknown = structuredClone(rendered); change(reply); assert.deepEqual(await renderOwnerCurrentMemory(()=>JSON.stringify(reply),captured),refuse("INVALID_REPLY"));
  }
  assert.deepEqual(await renderOwnerCurrentMemory(()=>JSON.stringify(rendered).replace('"status":"owner_rendered"','"status":"error","status":"owner_rendered"'),captured),refuse("INVALID_REPLY"));
  for (const change of [(r:any)=>{r.result.selected=[];},(r:any)=>{r.result.selected.push(r.result.selected[0]);},(r:any)=>{r.result.selected[0].bounds.end.item="2";},(r:any)=>{r.result.totalCounts.observations--;},(r:any)=>{r.result.selectedTextBytes++;},(r:any)=>{r.result.omittedCounts.reflections=0;},(r:any)=>{r.result.identity.window="2";}]) {
    const reply: unknown = structuredClone(selected); change(reply); assert.deepEqual(await selectOwnerMemoryOrientation(()=>JSON.stringify(reply),{ ...captured,maxRecords:1,maxTextBytes:65536 }),refuse("INVALID_REPLY"));
  }
  const owned = structuredClone(captured), renderedPending = renderOwnerCurrentMemory(async wire=>{ await Promise.resolve(); return raw.prepareMemoryView(wire); },owned);
  (owned.bodies[0].record as { text:string }).text="changed after capture"; assert.deepEqual(await renderedPending,rendered);
  assert.deepEqual(await native.selectOwnerMemoryOrientation({ ...captured,maxRecords:65,maxTextBytes:65536 }),refuse("INVALID_REQUEST"));
  const pure = JSON.stringify({ wireVersion:1, operation:"owner_render",...captured });
  for (const bad of [pure.replace('"wireVersion":1','"wireVersion":1,"wireVersion":1'),pure.replace('"operation":"owner_render"','"operation":"owner_render","scope":{}'),pure.replace('"fragment":null','"fragment":null,"fragment":"0"')]) assert.equal(JSON.parse(await raw.prepareMemoryView(bad)).code,"INVALID_REQUEST");
  assert.deepEqual(readFileSync(f.databasePath),original);
}

const messageEvent = (id: string, parentId: string | null, content: string, timestamp?: number) => ({ type: "message", id, parentId, ...(timestamp === undefined ? {} : { timestamp }), message: { role: "user", content } });
async function unitRequest(f: Awaited<ReturnType<typeof fixture>>, binding = native, batchMaxTokens = 1024) {
  const d = f.described!, store = binding.runtimeStore;
  const progress = ok(await store.readInstalledHistoricalObserverProgress({ ...d }));
  if (progress.cursor.stage !== "observer") assert.fail();
  const input = await f.historyInput(progress.cursor.nextOrdinal, progress.cursor.fragment ? 1 : Number(BigInt(d.descriptor.expectedEventCount) - BigInt(progress.cursor.nextOrdinal)));
  const savedPlan = progress.cursor.fragment ? ok(await store.readHistoricalFragmentPlan({ databasePath: d.databasePath, scope: d.scope, descriptor: d.descriptor, ordinal: progress.cursor.nextOrdinal })) : null;
  const { nativeGeneration: _, ...bound } = d.scope;
  return { input, progress, savedPlan, cutoffUnixMillis: setup.lookbackCutoffMs, batchMaxTokens, bound };
}
async function selectedUnit(f: Awaited<ReturnType<typeof fixture>>, binding = native, budget = 1024): Promise<HistoricalObserverUnit> {
  const unit = await prepareInstalledHistoricalObserverUnit(binding, await unitRequest(f, binding, budget));
  if (unit.kind === "cannot_fit" || unit.kind === "refused") assert.fail(JSON.stringify(unit));
  return unit;
}
async function commitUnit(f: Awaited<ReturnType<typeof fixture>>, unit: HistoricalObserverUnit, batchId: string) {
  // Clean-empty synthetic commits prove storage correspondence only, not worker execution.
  return ok(unit.kind === "fragment"
    ? await f.store.commitInstalledHistoricalObserverFragment({ ...f.historicalOwned, batchId, input: unit.input, records: [] })
    : await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId, input: unit.input, dispositions: unit.dispositions, records: [] }));
}

test("installed soft trigger: crossing whole prefix includes exclusions, unknown dates and displayed notice, then flushes the small tail", async t => {
  const notice = messageEvent("notice", "undated", "notice".repeat(400), 10);
  notice.message = { role: "custom", customType: "openclaw.context-compaction", display: true, content: notice.message.content } as typeof notice.message;
  const f = await fixture(false, false, [messageEvent("old", null, "excluded old", 1),
    { type: "compaction", id: "summary", parentId: "old", summary: "excluded generated", timestamp: 10, firstKeptEntryId: "old", tokensBefore: 12 },
    messageEvent("undated", "summary", "first".repeat(500)), notice, messageEvent("old-2", "notice", "small final tail", 10)]);
  try {
    const first = await selectedUnit(f); assert.equal(first.kind, "whole");
    assert.equal(first.input.endOrdinal, "4", "include the event crossing the soft target, but not the unrelated third evidence event"); assert.equal(first.sources.length, 2);
    assert.equal(first.sources[0].source.timestamp.kind, "unknown");
    assert.deepEqual(first.dispositions.map(d => d.disposition), [{ kind: "excluded", reason: "before_lookback" }, { kind: "excluded", reason: "generated_summary" }, { kind: "examined" }, { kind: "examined" }]);
    assert.deepEqual(first.sources.map(s => s.fields.capturedJson), first.input.entries.slice(2).map(e => e.rawJson));
    assert.ok(first.sources[1].fields.capturedJson.includes("openclaw.context-compaction"));
    const one = await native.prepareSourceFields({ sources: [first.sources[0].fields], maxOutputBytes: 65536 });
    const body = await native.prepareSourceFields({ sources: first.sources.map(s => s.fields), maxOutputBytes: 65536 });
    assert.equal(one.status, "ok"); assert.equal(body.status, "ok"); if (one.status !== "ok" || body.status !== "ok") assert.fail();
    assert.ok(Math.ceil(one.bodyBytes / 4) < 1024); assert.ok(Math.ceil(body.bodyBytes / 4) > 1024); assert.ok(!body.body.includes("excluded"));
    const before = readFileSync(f.databasePath); assert.deepEqual(await selectedUnit(f), first); assert.deepEqual(readFileSync(f.databasePath), before);
    await commitUnit(f, first, "whole-prefix");
    const second = await selectedUnit(f, loadNativeBinding(addon)); assert.equal(second.kind, "whole");
    assert.equal(second.input.startOrdinal, "4"); assert.equal(second.sources.length, 1);
    const tail = await native.prepareSourceFields({ sources: second.sources.map(s => s.fields), maxOutputBytes: 65536 });
    assert.equal(tail.status, "ok"); if (tail.status !== "ok") assert.fail(); assert.ok(Math.ceil(tail.bodyBytes / 4) < 1024);
    await commitUnit(f, second, "tail");
    assert.deepEqual(ok(await f.store.readInstalledHistoricalDispositions({ ...f.described!, startOrdinal: "0", limit: 16 })), [...first.dispositions, ...second.dispositions]);
    assert.equal(ok(await f.store.readInstalledHistoricalObserverProgress(f.described!)).revision, "2");
    t.diagnostic(`soft target=1024; first whole estimate=${Math.ceil(one.bodyBytes / 4)}; crossing pair estimate=${Math.ceil(body.bodyBytes / 4)}; tail estimate=${Math.ceil(tail.bodyBytes / 4)}`);
  } finally { f.clean(); }
});

test("installed soft trigger: an above-target indivisible whole is unchanged, and equality dispatches before the next event", async () => {
  const f = await fixture(false, false, [messageEvent("first", null, "雪".repeat(1500)), messageEvent("old-2", "first", "tail")]);
  try {
    const all = await selectedUnit(f, native, 1000000); assert.equal(all.kind, "whole"); assert.equal(all.sources.length, 2);
    const body = await native.prepareSourceFields({ sources: [all.sources[0].fields], maxOutputBytes: 65536 });
    assert.equal(body.status, "ok"); if (body.status !== "ok") assert.fail(); const estimate = Math.ceil(body.bodyBytes / 4); assert.ok(estimate > 1);
    const before = readFileSync(f.databasePath);
    const tiny = await selectedUnit(f, native, 1); assert.equal(tiny.kind, "whole"); assert.equal(tiny.input.endOrdinal, "1");
    assert.deepEqual(tiny.sources, all.sources.slice(0, 1)); assert.equal(tiny.input.entries[0].rawJson, all.input.entries[0].rawJson);
    const equal = await selectedUnit(f, native, estimate); assert.deepEqual(equal, tiny, "equality must stop after the complete first event");
    assert.deepEqual(readFileSync(f.databasePath), before);
  } finally { f.clean(); }
});

test("installed soft trigger: hard aggregate overflow returns the prior complete whole prefix", async () => {
  const f = await fixture(false, false, [messageEvent("first", null, "a".repeat(40000)), messageEvent("second", "first", "b".repeat(40000)), messageEvent("old-2", "second", "tail")]);
  try {
    const first = await selectedUnit(f, native, 1000000); assert.equal(first.kind, "whole"); assert.equal(first.input.endOrdinal, "1");
    const selection = await selectInstalledHistoricalEntryFields(native, { scope: f.described!.scope, descriptor: f.described!.descriptor, entry: (await unitRequest(f)).input.entries[1], cutoffUnixMillis: setup.lookbackCutoffMs });
    assert.equal(selection.status, "selected_fields");
    assert.deepEqual(await native.prepareSourceFields({ sources: [...first.sources.map(s => s.fields), ...selection.sources], maxOutputBytes: 65536 }), { wireVersion: 1, status: "error", code: "CANNOT_FIT" });
    await commitUnit(f, first, "hard-prefix");
    const tail = await selectedUnit(f, loadNativeBinding(addon), 1000000); assert.equal(tail.kind, "whole"); assert.equal(tail.input.startOrdinal, "1"); assert.equal(tail.input.endOrdinal, "3");
    assert.equal(tail.sources.length, 2); await commitUnit(f, tail, "hard-tail");
  } finally { f.clean(); }
});

test("installed soft trigger: a previously saved smaller v2 plan resumes unchanged below a target of one", async () => {
  const f = await fixture(false, false, [messageEvent("old-2", null, "雪".repeat(1500))]);
  try {
    const whole = await selectedUnit(f, native, 1000000); assert.equal(whole.kind, "whole");
    // Reproduce a legitimately persisted old small-ceiling plan through the actual
    // planner/commit APIs. This synthetic empty commit is not model examination.
    const planned = await native.planHistoricalFragments({ scope: f.described!.scope, descriptor: whole.input.descriptor, entry: whole.input.entries[0], selection: whole.sources[0].fields,
      selectionProfile: HISTORICAL_SELECTION_PROFILE, contextPaths: whole.sources[0].fields.valuePaths.filter(p => JSON.stringify(p) !== '["message","content"]'), sourceEnvelopeMaxBytes: "4096" });
    assert.equal(planned.status, "ok"); if (planned.status !== "ok") assert.fail(); const plan = planned.result; assert.ok(plan.fragments.length > 1);
    ok(await f.store.commitInstalledHistoricalObserverFragment({ ...f.historicalOwned, batchId: "saved-small-first", input: { descriptor: whole.input.descriptor, expectedStageRevision: "0", entry: whole.input.entries[0], plan, fragmentIndex: "0" }, records: [] }));
    const reopened = loadNativeBinding(addon), request = await unitRequest(f, reopened, 1), before = readFileSync(f.databasePath);
    assert.deepEqual(request.savedPlan, plan);
    const next = await prepareInstalledHistoricalObserverUnit(reopened, request); assert.equal(next.kind, "fragment");
    assert.equal(next.input.fragmentIndex, "1"); assert.deepEqual(next.input.plan, plan); assert.equal(next.input.plan.manifest.bodyLimit, "4096");
    const fields = await reopened.prepareSourceFields({ sources: next.sources.map(s => s.fields), maxOutputBytes: 65536 });
    assert.equal(fields.status, "ok"); if (fields.status !== "ok") assert.fail(); assert.ok(fields.bodyBytes <= 4096); assert.ok(Math.ceil(fields.bodyBytes / 4) > 1);
    assert.deepEqual(readFileSync(f.databasePath), before); assert.deepEqual(ok(await reopened.runtimeStore.readInstalledHistoricalObserverProgress(f.described!)), request.progress);
    await commitUnit(f, next, "saved-small-next");
  } finally { f.clean(); }
});

test("installed hard fit: unsplittable structured evidence holds without progress regardless of soft target", async () => {
  const event = { type: "message", id: "opaque", parentId: null, message: { role: "assistant", content: [{ type: "toolCall", id: "call", name: "tool", arguments: { opaque: "x".repeat(100000) } }] } };
  const f = await fixture(false, false, [event, messageEvent("old-2", "opaque", "must not skip")]);
  try {
    const request = await unitRequest(f), entry = request.input.entries[0];
    const selection = await selectInstalledHistoricalEntryFields(native, { scope: f.described!.scope, descriptor: request.input.descriptor, entry, cutoffUnixMillis: request.cutoffUnixMillis });
    assert.equal(selection.status, "selected_fields");
    const hard = await native.prepareSourceFields({ sources: selection.sources, maxOutputBytes: 65536 });
    assert.equal(hard.status, "error"); if (hard.status !== "error") assert.fail(); assert.equal(hard.code, "CANNOT_FIT");
    const bytes = readFileSync(f.databasePath);
    for (const batchMaxTokens of [1, 1000000]) assert.deepEqual(await prepareInstalledHistoricalObserverUnit(native, { ...request, batchMaxTokens }), { kind: "cannot_fit" });
    assert.deepEqual(readFileSync(f.databasePath), bytes); assert.deepEqual(ok(await f.store.readInstalledHistoricalObserverProgress(f.described!)), request.progress);
    assert.deepEqual(ok(await f.store.readInstalledHistoricalDispositions({ ...f.described!, startOrdinal: "0", limit: 16 })), []);
  } finally { f.clean(); }
});

test("installed source budget: exclusions then saved quoting/Unicode fragments, reopen, exact coverage and immutable failure progress", async t => {
  const interior = '雪🌿\\\"\\\\\\n\\u0061\\uD83D\\uDE00'.repeat(3000);
  // The stored raw lexemes, not decoded model text, are the coverage oracle.
  const g = await fixture(false, false, [messageEvent("old", null, "excluded old", 1), messageEvent("large", "old", interior, 10), messageEvent("old-2", "large", "tail", 10)]);
  try {
    const excluded = await selectedUnit(g); assert.equal(excluded.kind, "exclusions_only");
    assert.equal(excluded.input.endOrdinal, "1"); assert.deepEqual(excluded.sources, []);
    await commitUnit(g, excluded, "excluded-prefix");
    const first = await selectedUnit(g); assert.equal(first.kind, "fragment"); if (first.kind !== "fragment") assert.fail();
    assert.equal(first.input.plan.manifest.format, "om-historical-fragment-plan-v2");
    assert.equal(first.input.plan.manifest.fragmentationProfile, "installed-source-envelope-v1");
    assert.equal(first.input.plan.manifest.bodyLimit, "65536"); assert.ok(first.input.plan.fragments.length >= 2);
    const original = first.input.entry.rawJson, oracle = JSON.stringify(JSON.parse(original).message.content).slice(1, -1);
    const before = readFileSync(g.databasePath); assert.deepEqual(await selectedUnit(g), first); assert.deepEqual(readFileSync(g.databasePath), before);
    const overTargetRequest = await unitRequest(g, native, 1);
    assert.deepEqual(await prepareInstalledHistoricalObserverUnit(native, overTargetRequest), first, "soft target cannot affect a new hard-bound plan or its first fragment");
    assert.deepEqual(readFileSync(g.databasePath), before);
    await commitUnit(g, first, "fragment-0");
    const reopened = loadNativeBinding(addon), resume = await unitRequest(g, reopened), saved = resume.savedPlan!;
    assert.equal(resume.progress.cursor.stage, "observer"); assert.deepEqual(saved, first.input.plan);
    const checkpoint = readFileSync(g.databasePath);
    const child = spawnSync(process.execPath, ["--conditions=development", "--input-type=module", "-e", `
      import assert from 'node:assert/strict';
      import { loadNativeBinding } from ${JSON.stringify(fileURLToPath(new URL("../../../core/src/bridge.ts", import.meta.url)))};
      import { prepareInstalledHistoricalObserverUnit } from ${JSON.stringify(fileURLToPath(new URL("./historical-observer-unit.ts", import.meta.url)))};
      const binding = loadNativeBinding(${JSON.stringify(addon)}), store = binding.runtimeStore;
      const d = ${JSON.stringify(g.described)};
      const ok = r => { assert.equal(r.status, 'ok'); return r.result; };
      const progress = ok(await store.readInstalledHistoricalObserverProgress(d));
      const { expected, ...read } = d;
      const savedPlan = ok(await store.readHistoricalFragmentPlan({ ...read, ordinal: progress.cursor.nextOrdinal }));
      const headers = ok(await store.readHistoricalSourceHeaders({ ...read, startOrdinal: progress.cursor.nextOrdinal, limit: 1, maxBytes: 2097152 }));
      const bodies = ok(await store.readHistoricalEntriesBound({ ...read, headers: headers.headers, maxBytes: 2097152 }));
      const unit = await prepareInstalledHistoricalObserverUnit(binding, { input: { descriptor: d.descriptor, expectedStageRevision: progress.revision, startOrdinal: progress.cursor.nextOrdinal, endOrdinal: bodies.nextOrdinal, entries: bodies.entries, limit: 1, maxBytes: 2097152 }, progress, savedPlan, cutoffUnixMillis: ${JSON.stringify(setup.lookbackCutoffMs)}, batchMaxTokens: 1, bound: ${JSON.stringify(resume.bound)} });
      assert.equal(unit.kind, 'fragment');
      console.log(JSON.stringify({ index: unit.input.fragmentIndex, digest: unit.input.plan.manifestDigest, sourceId: unit.sources[0].source.entryId }));
    `], { encoding: "utf8", timeout: 15000 });
    assert.equal(child.status, 0, child.stderr);
    assert.deepEqual(JSON.parse(child.stdout), { index: "1", digest: saved.manifestDigest, sourceId: saved.fragments[1].fragmentId });
    const lowered = await prepareInstalledHistoricalObserverUnit(reopened, { ...resume, batchMaxTokens: 1 });
    assert.equal(lowered.kind, "fragment"); assert.deepEqual(lowered.input.plan, saved); assert.equal(lowered.input.fragmentIndex, "1");
    for (const change of [(p: any) => { p.manifest.bodyLimit = "4092"; }, (p: any) => { p.manifest.fragmentationProfile = "unknown"; }, (p: any) => { p.manifest.coverageParts[0].fieldIndex = "1"; }, (p: any) => { p.fragments[0].bodyDigest = "0".repeat(64); }]) {
      const tampered = structuredClone(saved); change(tampered);
      assert.deepEqual(await prepareInstalledHistoricalObserverUnit(reopened, { ...resume, savedPlan: tampered }), { kind: "refused" });
      assert.equal((await reopened.runtimeStore.commitInstalledHistoricalObserverFragment({ ...g.historicalOwned, batchId: "tampered", input: { ...first.input, expectedStageRevision: "2", plan: tampered, fragmentIndex: "1" }, records: [] })).status, "error");
    }
    assert.deepEqual(readFileSync(g.databasePath), checkpoint);
    assert.deepEqual(ok(await reopened.runtimeStore.readInstalledHistoricalObserverProgress(g.described!)), resume.progress);
    const next = await selectedUnit(g, reopened, 1000000); assert.equal(next.kind, "fragment"); if (next.kind !== "fragment") assert.fail();
    assert.equal(next.input.fragmentIndex, "1"); assert.deepEqual(next.input.plan, saved, "soft-target changes never repartition a saved plan");
    let joined = "", count = 0;
    const bodyBytes: number[] = [];
    for (let i = 0; i < saved.fragments.length; i++) {
      const unit: HistoricalObserverUnit = i === 0 ? first : await selectedUnit(g, reopened, i % 2 ? 1 : 1000000);
      if (unit.kind !== "fragment") assert.fail(); assert.equal(unit.input.fragmentIndex, String(i)); assert.deepEqual(unit.input.plan, saved);
      assert.equal(unit.sources[0].source.entryId, saved.fragments[i].fragmentId);
      const prepared = await reopened.prepareSourceFields({ sources: unit.sources.map(s => s.fields), maxOutputBytes: 65536 });
      assert.equal(prepared.status, "ok"); if (prepared.status !== "ok") assert.fail(); assert.ok(Math.ceil(prepared.bodyBytes / 4) <= 16384); bodyBytes.push(prepared.bodyBytes);
      const fields = JSON.parse(JSON.parse(prepared.body).sources[0].fields[0].valueJson).fields;
      for (const field of fields) if (JSON.stringify(field.path) === JSON.stringify(["message", "content"])) {
        if (field.kind === "json_string_slice") { assert.equal(field.start, Buffer.byteLength(joined)); joined += field.sliceJson.slice(1, -1); }
        else joined += field.valueJson.slice(1, -1);
        count++;
      }
      if (i > 0) await commitUnit(g, unit, `fragment-${i}`);
      const dispositions = ok(await reopened.runtimeStore.readInstalledHistoricalDispositions({ ...g.described!, startOrdinal: "0", limit: 16 }));
      assert.equal(dispositions.some(d => d.ordinal === "1"), i === saved.fragments.length - 1);
    }
    assert.ok(count >= 2); assert.equal(joined, oracle); assert.ok(bodyBytes.some(bytes => Math.ceil(bytes / 4) > 1024));
    t.diagnostic(`persisted fragments=${saved.fragments.length}; canonical bodyBytes=${bodyBytes.join(",")}; content raw lexeme bytes=${Buffer.byteLength(joined)}; fresh-process next index=1`);
    const tail = await selectedUnit(g, reopened); assert.equal(tail.kind, "whole"); assert.equal(tail.input.startOrdinal, "2");
    await commitUnit(g, tail, "tail");
  } finally { g.clean(); }
});

for (const wholePrefix of [false, true]) test(`installed source budget: ${wholePrefix ? "whole checkpoint then fragment" : "fragment at ordinal zero"} resumes the exact saved next unit`, async () => {
  const events = [messageEvent("large", wholePrefix ? "whole" : null, "雪\\\"\\\\".repeat(10000)), messageEvent("old-2", "large", "tail")];
  if (wholePrefix) events.unshift(messageEvent("whole", null, "whole prefix"));
  const f = await fixture(false, false, events);
  try {
    if (wholePrefix) {
      const first = await selectedUnit(f); assert.equal(first.kind, "whole"); assert.equal(first.input.endOrdinal, "1");
      await commitUnit(f, first, "whole");
    }
    const first = await selectedUnit(f); assert.equal(first.kind, "fragment");
    await commitUnit(f, first, "fragment-first");
    const next = await selectedUnit(f, loadNativeBinding(addon)); assert.equal(next.kind, "fragment");
    assert.equal(next.input.fragmentIndex, "1"); assert.deepEqual(next.input.plan, first.input.plan);
    assert.equal(next.input.entry.ordinal, wholePrefix ? "1" : "0");
    assert.equal(next.input.expectedStageRevision, wholePrefix ? "2" : "1");
    assert.notEqual(next.sources[0].source.entryId, first.sources[0].source.entryId);
    await commitUnit(f, next, "fragment-next");
  } finally { f.clean(); }
});

test("installed source budget: unresolved next evidence never gets a disposition or skips to a later event", async () => {
  const f = await fixture(false, false, [messageEvent("first", null, "verified prefix"),
    { ...messageEvent("unsupported", "first", "unresolved", 1), unknownMetadata: true }, messageEvent("old-2", "unsupported", "must not skip")]);
  try {
    const first = await selectedUnit(f); assert.equal(first.kind, "whole"); assert.equal(first.input.endOrdinal, "1");
    assert.deepEqual(first.dispositions, [{ ordinal: "0", disposition: { kind: "examined" } }]);
    await commitUnit(f, first, "verified-prefix");
    const bytes = readFileSync(f.databasePath);
    assert.deepEqual(await prepareInstalledHistoricalObserverUnit(native, await unitRequest(f)), { kind: "refused" });
    assert.deepEqual(readFileSync(f.databasePath), bytes);
    assert.equal(ok(await f.store.readInstalledHistoricalObserverProgress(f.described!)).revision, "1");
    assert.deepEqual(ok(await f.store.readInstalledHistoricalDispositions({ ...f.described!, startOrdinal: "0", limit: 16 })), first.dispositions);
  } finally { f.clean(); }
});

// Staged owner-store witness. Run only with the parent's matched API-32 addon.
// Real synthetic installed stage commits, no model/host permission claims.
const maintenanceIdentity = (policy = "synthetic-policy-v1") => ({ pressure:"100000",target:"1",renderer:"om-owner-memory-jsonl-v1",estimator:"utf8-ceil-div4-v1",policy,operatorRetry:null });
async function ownerView(f: Awaited<ReturnType<typeof fixture>>, store = f.store, upperRevision: string | null = null) {
  const snapshot = ok(await store.readOwnerActiveMemorySnapshot({ ...f.scoped,owner:f.expected.owner,window:f.expected.activeWindow,upperRevision }));
  const bodies = await Promise.all(snapshot.active.map(async p => { const b=ok(await store.readOwnerRecordBound({ ...f.scoped,header:p.header,upperRevision:snapshot.cut,maxBytes }));assert.ok(b);return b; }));
  return { snapshot,bodies };
}
function pressureSummary(r: Extract<RenderOwnerCurrentMemoryResult,{status:"owner_rendered"}>) {
  const {textSha256,emittedBytes,estimatedTokens,selectedIds}=r.result;return {textSha256,emittedBytes,estimatedTokens,selectedIds};
}
async function seedMixedMaintenance(f: Awaited<ReturnType<typeof fixture>>) {
  const input=await f.historyInput("0",3);
  ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned,batchId:"maintenance-history",input,
    dispositions:[{ordinal:"0",disposition:{kind:"excluded",reason:"before_lookback"}},{ordinal:"1",disposition:{kind:"examined"}},{ordinal:"2",disposition:{kind:"excluded",reason:"generated_summary"}}],
    records:["history-a","history-b"].map(id=>record(id,{kind:"observation",sources:[input.entries[1].source]})) }));
  ok(await f.store.commitOwnerReflector({ ...f.scoped,batchId:"maintenance-reflect-history",input:await f.page(),records:[record("reflection-history",{kind:"reflection",observationIds:["history-a","history-b"]})] }));
  const live=await f.ready();
  ok(await f.store.commitInstalledObserver({ ...f.owned,batchId:"maintenance-live",input:live,records:["live-a","live-b"].map(id=>record(id,{kind:"observation",sources:[live.messages[0].binding.source]})) }));
  ok(await f.store.commitOwnerReflector({ ...f.scoped,batchId:"maintenance-reflect-live",input:await f.page(),records:[record("reflection-live",{kind:"reflection",observationIds:["live-a","live-b"]})] }));
}
test("owner finalization store: real recorder conversion compares once, stays read-only and saves the unchanged exact proposal for both kinds", async () => {
  for (const kind of ["observation", "reflection"] as const) {
    const f = await fixture(true);
    try {
      function clean(id: string, derivation: MemoryRecord["derivation"]): MemoryRecord {
        const r = record(id, derivation); return { ...r, text: `${id} synthetic before `.repeat(100), metadata: { ...r.metadata,
          proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" } } };
      }
      const accepted = await f.ready();
      ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "finalize-seed", input: accepted,
        records: ["one", "two", "unused"].map(id => clean(id, { kind: "observation", sources: [accepted.messages[0].binding.source] })) }));
      ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "finalize-reflect", input: await f.page(),
        records: ["r1", "r2", "unused-r"].map(id => clean(id, { kind: "reflection", observationIds: ["one", "two"] })) }));
      const view = await ownerView(f), request = { ...view, stage: "installed_maintenance" as const, recordKind: kind, classificationMode: "not_configured" as const,
        pressureTokens: "100000", targetTokens: "1", maxCandidates: 2, maxCandidateTextBytes: 65536, maxOrientationRecords: 64, maxOrientationTextBytes: 65536, maxOutputBytes: maxBytes };
      const result = await native.prepareInstalledMaintenanceCandidate(request); if (result.status !== "candidate") assert.fail(JSON.stringify(result));
      const { recorder, ...candidate } = result, [first, second] = candidate.recorderRequest.references.map(r => r.id);
      const captured = validateInstalledMaintenance(JSON.stringify(candidate), captureInstalledMaintenance(request)).captured;
      const memberships = ok(await f.store.readOwnerMemberships({ ...f.scoped, owner: view.snapshot.owner, window: view.snapshot.window, cut: view.snapshot.cut, headers: view.snapshot.active.map(p => p.header) }));
      assert.equal((await recorder.submit(JSON.stringify({ outcome: "complete", additions: [{ localKey: second, text: "short", importance: "high", proposedClassification: { state: "not_configured" }, parentIds: [second, first] }], changes: [
        { recordId: first, action: { action: "remove", reason: "superseded", rationale: "synthetic", replacements: [{ kind: "addition", localKey: second }, { kind: "existing", id: second }] } },
        { recordId: second, action: { action: "remove", reason: "superseded", rationale: "synthetic", replacements: [{ kind: "addition", localKey: second }] } }] }))).status, "complete");
      const draft = await recorder.finish("clean"); if (draft.status !== "draft") assert.fail();
      const attempt = ok(await f.store.beginOwnerMaintenance({ ...f.scoped, snapshot: view.snapshot, kind, attemptId: `${kind}-finalize`, identity: maintenanceIdentity() }));
      const before = readFileSync(f.databasePath); let calls = 0;
      const finalized = await finalizeOwnerMaintenanceProposal({ request, candidate, draft, recorded: captured,
        fullReads: memberships.map(membership => ({ membership, body: view.bodies.find(b => b.header.id === membership.record.header.id)! })), attempt,
        batchId: `${kind}-finalize-batch`, additionIds: [{ localKey: second, id: `${kind}-durable` }], policyRevision: "synthetic-policy-v1",
        admissions: [{ localKey: second, admission: { proposed: { kind: "not_configured" }, admitted: { kind: "not_configured" } } }] },
      { async compareOwnerMaintenance(input) { calls++; assert.deepEqual(input.supportBodies.map(b => b.header.id), [second, first]); return native.compareOwnerMaintenance(input); } });
      assert.equal(calls, 1); assert.deepEqual(readFileSync(f.databasePath), before, "the finalizer performs no store effect");
      const saved = ok(await f.store.publishOwnerMaintenance({ ...f.scoped, proposal: finalized.proposal, expectedComparedDigest: finalized.expectedComparedDigest }));
      assert.deepEqual(saved.addedIds, [`${kind}-durable`]); assert.equal(saved.digest, finalized.expectedComparedDigest);
      const reopened = loadNativeBinding(addon).runtimeStore;
      assert.deepEqual(ok(await reopened.readOwnerMaintenanceBatch({ ...f.scoped, owner: view.snapshot.owner, window: view.snapshot.window,
        batchId: finalized.proposal.batchId, expectedDigest: finalized.expectedComparedDigest })), saved);
      const after = await ownerView(f, reopened), rendered = await native.renderOwnerCurrentMemory(after); if (rendered.status !== "owner_rendered") assert.fail();
      assert.deepEqual(pressureSummary(rendered), finalized.comparison.hypotheticalAfter);
      const added = after.bodies.find(b => b.header.id === `${kind}-durable`)!; assert.deepEqual(added.record, finalized.proposal.additions[0]);
      assert.deepEqual(await ownerView(f, reopened, view.snapshot.cut), view);
    } finally { f.clean(); }
  }
});

test("owner maintenance store: actual compare-save-reopen-render both kinds with mixed history/live and retained fixed cuts",async()=>{
  for(const kind of ["observation","reflection"] as const) {
    const f=await fixture();
    try {
      await seedMixedMaintenance(f);
      const before=await ownerView(f), headers=before.snapshot.active.filter(p=>p.header.kind===kind).map(p=>p.header);
      const fullyRead=ok(await f.store.readOwnerMemberships({ ...f.scoped,owner:f.expected.owner,window:"1",cut:before.snapshot.cut,headers }));
      const attempt=ok(await f.store.beginOwnerMaintenance({ ...f.scoped,snapshot:before.snapshot,kind,attemptId:`${kind}-attempt`,identity:maintenanceIdentity() }));
      const proposal: OwnerMaintenanceProposal={attempt,snapshot:before.snapshot,batchId:`${kind}-batch`,fullyRead,
        additions:[{...record("consolidated",kind==="observation"?{kind:"consolidated_observation",observationIds:headers.map(h=>h.id)}:{kind:"consolidated_reflection",reflectionIds:headers.map(h=>h.id)}),text:"short"}],
        changes:headers.map(h=>({recordId:h.id,action:{action:"remove",reason:"superseded",rationale:"synthetic consolidation",replacements:["consolidated"]}}))};
      const supportBodies=before.bodies.filter(b=>b.header.kind===kind), comparison=await native.compareOwnerMaintenance({...before,proposal,supportBodies,targetTokens:"1"});
      assert.equal(comparison.status,"owner_compared");if(comparison.status!=="owner_compared")assert.fail(JSON.stringify(comparison));
      // Neither this digest nor noWorse is a publication grant.
      const request={...f.scoped,proposal,expectedComparedDigest:comparison.result.proposalDigest};
      assert.deepEqual(await f.store.publishOwnerMaintenance({...request,expectedComparedDigest:"0".repeat(64)}),{wireVersion:3,status:"error",code:"MAINTENANCE_CONFLICT"});
      const saved=ok(await f.store.publishOwnerMaintenance(request));
      assert.deepEqual(saved.addedIds,["consolidated"]);assert.equal(saved.outcome,"completed");
      const reopened=loadNativeBinding(addon).runtimeStore;
      assert.deepEqual(ok(await reopened.readOwnerMaintenanceBatch({...f.scoped,owner:f.expected.owner,window:"1",batchId:proposal.batchId,expectedDigest:saved.digest})),saved);
      assert.deepEqual(ok(await reopened.readOwnerMaintenanceAttempt({...f.scoped,owner:f.expected.owner,window:"1",kind,attemptId:attempt.id})),{attempt,outcome:"completed",batchId:saved.batchId});
      const after=await ownerView(f,reopened), rendered=await native.renderOwnerCurrentMemory(after);
      assert.equal(rendered.status,"owner_rendered");if(rendered.status!=="owner_rendered")assert.fail(JSON.stringify(rendered));
      assert.deepEqual(pressureSummary(rendered),comparison.result.hypotheticalAfter);
      assert.deepEqual(await ownerView(f,reopened,before.snapshot.cut),before);
      assert.deepEqual(ok(await reopened.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:"1",cut:before.snapshot.cut,headers})),fullyRead);
      const removed=ok(await reopened.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:"1",cut:after.snapshot.cut,headers}));
      assert.ok(removed.every(m=>m.state==="removed"&&m.event?.batchId===saved.batchId));
      // Measured-render-size-only change after our own output does not rearm.
      assert.deepEqual(await reopened.beginOwnerMaintenance({...f.scoped,snapshot:after.snapshot,kind,attemptId:"measured-size-only",identity:maintenanceIdentity()}),{wireVersion:3,status:"error",code:"UNCHANGED_MAINTENANCE_TRIGGER"});
      // Configured threshold is transported verbatim, not substituted with the
      // measured size. Effective policy identity remains the caller's assertion.
      assert.deepEqual(await reopened.beginOwnerMaintenance({...f.scoped,snapshot:after.snapshot,kind,attemptId:"threshold-only",identity:{...maintenanceIdentity(),pressure:"200000"}}),{wireVersion:3,status:"error",code:"UNCHANGED_MAINTENANCE_TRIGGER"});
      // Exact replay is a caller choice here, never an automatic wrapper retry.
      assert.deepEqual(ok(await reopened.publishOwnerMaintenance(request)),saved);
      assert.equal(ok(await reopened.readOwnerMaintenanceBatch({...f.scoped,owner:f.expected.owner,window:"1",batchId:"absent",expectedDigest:saved.digest})),null);
      assert.deepEqual(await reopened.readOwnerMaintenanceBatch({...f.scoped,owner:f.expected.owner,window:"1",batchId:saved.batchId,expectedDigest:"0".repeat(64)}),{wireVersion:3,status:"error",code:"MAINTENANCE_CONFLICT"});
      for(const mutate of [(r:any)=>r.scope.nativeGeneration="not-acquired",(r:any)=>r.owner.sessionId="foreign",(r:any)=>r.window="2"]) {
        const r=structuredClone({...f.scoped,owner:f.expected.owner,window:"1",batchId:saved.batchId,expectedDigest:saved.digest});mutate(r);
        assert.equal((await reopened.readOwnerMaintenanceBatch(r)).status,"error");
        const nativeReply=JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({wireVersion:3,databasePath:r.databasePath,command:{operation:"read_owner_maintenance_batch",scope:r.scope,owner:r.owner,window:r.window,batchId:r.batchId,expectedDigest:r.expectedDigest}})));
        assert.equal(nativeReply.status,"error");
      }
    } finally { f.clean(); }
  }
});
test("owner maintenance store: actual membership-only, no-progress, exact failure and future membership receipts",async()=>{
  const f=await fixture(true);
  try {
    const input=await f.ready();ok(await f.store.commitInstalledObserver({...f.owned,batchId:"seed-memberships",input,records:[record("original",{kind:"observation",sources:[input.messages[0].binding.source]})]}));
    ok(await f.store.commitOwnerReflector({...f.scoped,batchId:"examine",input:await f.page(),records:[]}));
    const old=await ownerView(f), header=old.snapshot.active[0].header;
    const future=ok(await f.store.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:"1",cut:"0",headers:[header]}));
    assert.equal(future[0].state,"not_yet_in_window");assert.equal(future[0].event,null);
    for(const mode of ["remove","restore","empty"] as const) {
      const view=await ownerView(f), attempt=ok(await f.store.beginOwnerMaintenance({...f.scoped,snapshot:view.snapshot,kind:"observation",attemptId:mode,identity:maintenanceIdentity(`synthetic-${mode}`)}));
      const fullyRead=mode==="empty"?[]:ok(await f.store.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:"1",cut:view.snapshot.cut,headers:[header]}));
      const proposal:OwnerMaintenanceProposal={attempt,snapshot:view.snapshot,batchId:mode,fullyRead,additions:[],changes:mode==="empty"?[]:[{recordId:"original",action:mode==="restore"?{action:"restore",rationale:"synthetic restore"}:{action:"remove",reason:"low_value",rationale:"synthetic removal",replacements:[]}}]};
      const supportBodies=mode==="empty"?[]:[ok(await f.store.readOwnerRecordBound({...f.scoped,header,upperRevision:view.snapshot.cut,maxBytes}))!];
      const compared=await native.compareOwnerMaintenance({...view,proposal,supportBodies,targetTokens:"1"});assert.equal(compared.status,"owner_compared");if(compared.status!=="owner_compared")assert.fail(JSON.stringify(compared));
      const saved=ok(await f.store.publishOwnerMaintenance({...f.scoped,proposal,expectedComparedDigest:compared.result.proposalDigest}));
      assert.equal(saved.outcome,mode==="empty"?"no_progress":"completed");assert.deepEqual(saved.addedIds,[]);assert.ok(BigInt(saved.committedRevision)>BigInt(view.snapshot.cut));
      assert.equal(saved.afterVersion,mode==="empty"?saved.beforeVersion:saved.committedRevision);
      const batchRequest={...f.scoped,owner:f.expected.owner,window:"1",batchId:saved.batchId,expectedDigest:saved.digest};
      assert.deepEqual(ok(await loadNativeBinding(addon).runtimeStore.readOwnerMaintenanceBatch(batchRequest)),saved);
      // Corrupt real read receipts only. All writes above used the actual addon.
      const wire={wireVersion:3,databasePath:f.databasePath,command:{operation:"read_owner_maintenance_batch",scope:f.scope,owner:f.expected.owner,window:"1",batchId:saved.batchId,expectedDigest:saved.digest}};
      const receipt=await raw.runtimeStoreCommand(JSON.stringify(wire));
      for(const malformed of [receipt.replace('"batchId":','"batchId":"substituted","batchId":'),receipt.replace('"committedRevision":"'+saved.committedRevision+'"','"committedRevision":'+saved.committedRevision)])assert.deepEqual(await createRuntimeStore(()=>malformed).readOwnerMaintenanceBatch(batchRequest),{wireVersion:3,status:"error",code:"INVALID_REPLY"});
      const encoded=JSON.stringify(wire);
      for(const malformed of [encoded.replace('"expectedDigest":','"unexpected":true,"expectedDigest":'),encoded.replace('"window":"1"','"window":"1","window":"1"')])assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(malformed)),{wireVersion:3,status:"error",code:"INVALID_REQUEST"});
      const rendered=await native.renderOwnerCurrentMemory(await ownerView(f,loadNativeBinding(addon).runtimeStore));assert.equal(rendered.status,"owner_rendered");if(rendered.status!=="owner_rendered")assert.fail();
      assert.deepEqual(pressureSummary(rendered),compared.result.hypotheticalAfter);
    }
    const view=await ownerView(f), attempt=ok(await f.store.beginOwnerMaintenance({...f.scoped,snapshot:view.snapshot,kind:"observation",attemptId:"failure",identity:maintenanceIdentity("synthetic-failure")}));
    const failed=ok(await f.store.failOwnerMaintenance({...f.scoped,attempt}));assert.deepEqual(failed,{attempt,outcome:"failed",batchId:null});
    assert.deepEqual(ok(await loadNativeBinding(addon).runtimeStore.readOwnerMaintenanceAttempt({...f.scoped,owner:f.expected.owner,window:"1",kind:"observation",attemptId:attempt.id})),failed);
    assert.equal(ok(await f.store.readOwnerMaintenanceAttempt({...f.scoped,owner:f.expected.owner,window:"1",kind:"observation",attemptId:"missing"})),null);
    assert.deepEqual(await ownerView(f,f.store,old.snapshot.cut),old);
  } finally { f.clean(); }
});
test("actual addon: exact evidence transport preserves mixed-origin identity, frozen cuts and selected payloads", async () => {
  const f = await fixture(false, true, undefined, true);
  try {
    assert.equal(native.getBindingInfo().apiVersion, 35);
    const first = await f.historyInput("0", 1);
    ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "exact-event", input: first, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [record("exact-event", { kind: "observation", sources: [first.entries[0].source] })] }));
    const input = await f.historyInput("1", 1), e = input.entries[0];
    const pure = { scope: f.described!.scope, descriptor: input.descriptor, entry: e, selection: { sourceId: e.source.entryId, capturedJson: e.rawJson, objectPaths: [[]], valuePaths: [["text"], ["context"]], excludedPaths: [] }, selectionProfile: "openclaw-2026.11.5/historical-event-v1" as const, contextPaths: [["context"]] };
    const planned = await native.planHistoricalFragments(pure); if (planned.status !== "ok") assert.fail(JSON.stringify(planned)); const plan = planned.result;
    assert.ok(plan.fragments.length > 1);
    for (let i = 0; i < plan.fragments.length; i++) ok(await f.store.commitInstalledHistoricalObserverFragment({ ...f.historicalOwned, batchId: `exact-fragment-${i}`, input: { descriptor: input.descriptor, expectedStageRevision: String(i + 1), entry: e, plan, fragmentIndex: String(i) }, records: [record(`exact-fragment-${i}`, { kind: "observation", sources: [{ ...e.source, entryId: plan.fragments[i].fragmentId, contentDigest: plan.fragments[i].bodyDigest }] })] }));
    const last = await f.historyInput("2", 1);
    ok(await f.store.commitInstalledHistoricalObserver({ ...f.historicalOwned, batchId: "exact-tail", input: last, dispositions: [{ ordinal: "2", disposition: { kind: "excluded", reason: "generated_summary" } }], records: [] }));
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "exact-history-reflected", input: await f.page(), records: [] }));
    const live = await f.ready();
    ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "exact-live-0", input: live, records: [] }));
    const next = f.capture(1), exactRaw = '{"role":"assistant","content":"雪\\u0061","timestamp":-9223372036854775808,"x":1,"x":2}', sibling = '{"role":"user","content":"DO NOT LEAK SIBLING"}';
    next.messagesJson = `[ ${exactRaw}, ${sibling} ]`;
    next.target.deliveredMessagesDigest.value = createHash("sha256").update("om-delivered-messages-json-v1\0").update(next.messagesJson).digest("hex");
    ok(await f.store.captureTurnWithBackfill(next));
    const accepted = await f.ready();
    ok(await f.store.commitInstalledObserver({ ...f.owned, batchId: "exact-live", input: accepted, records: [record("exact-live", { kind: "observation", sources: [accepted.messages[0].binding.source] })] }));
    const snapshot = ok(await f.store.readOwnerActiveMemorySnapshot({ ...f.scoped, owner: f.expected.owner, window: "1", upperRevision: null }));
    const store = loadNativeBinding(addon).runtimeStore, owner = f.expected.owner;
    const before = readFileSync(f.databasePath);
    for (const id of ["exact-event", "exact-fragment-0", "exact-live"]) {
      const lookup = { ...f.scoped, owner, recordId: id, upperRevision: snapshot.cut, maxBytes: 1048576 };
      const selected = ok(await store.readOwnerRecordHeader(lookup)); assert.ok(selected.header); const h = selected.header;
      assert.deepEqual(h, snapshot.active.find(p => p.header.id === id)!.header);
      assert.equal("record" in selected, false);
      assert.equal(ok(await store.readOwnerRecordHeader({ ...lookup, upperRevision: "0" })).header, null);
      assert.equal(ok(await store.readOwnerRecordHeader({ ...lookup, recordId: "absent" })).header, null);
      assert.deepEqual(await store.readOwnerRecordHeader({ ...lookup, upperRevision: (BigInt(snapshot.cut) + 1n).toString() }), { wireVersion: 3, status: "error", code: "INVALID_REQUEST" });
      const edge = h.lineage[0]; if (edge.kind !== "terminal") assert.fail();
      const scoped = { databasePath: f.databasePath, scope: edge.reference.scope, owner, maxBytes: 2097152 };
      const request = { ...scoped, reference: edge.reference };
      const header = ok(await store.readTerminalSourceHeader(request)); assert.ok(header);
      const bodyRequest = { ...scoped, header }, bound = ok(await store.readTerminalSourceBound(bodyRequest)); assert.ok(bound);
      assert.deepEqual(Object.keys(bound), ["header", "body"]); assert.deepEqual(bound.header, header);
      if (id === "exact-event") { assert.equal(bound.body, first.entries[0].rawJson); assert.equal(header.container.kind, "historical_event"); if (header.container.kind !== "historical_event") assert.fail(); assert.equal(header.container.header.origin.acceptance, "acceptance_unknown"); }
      if (id === "exact-live") { assert.equal(bound.body, exactRaw); assert.equal(bound.body.includes("DO NOT LEAK SIBLING"), false); assert.equal(header.container.kind, "accepted"); assert.equal(accepted.messages[0].binding.source.timestamp.kind, "unix_millis"); }
      if (id === "exact-fragment-0") { const rendered = await native.renderHistoricalFragment({ ...pure, plan, fragmentIndex: "0" }); if (rendered.status !== "ok") assert.fail(); assert.equal(bound.body, rendered.result.body); assert.notEqual(bound.body, e.rawJson); assert.ok(bound.body.length < e.rawJson.length); assert.equal(header.container.kind, "historical_fragment"); }
      const rawHeader = { wireVersion: 3, databasePath: f.databasePath, command: { operation: "read_terminal_source_header", scope: scoped.scope, owner, reference: edge.reference, maxBytes: scoped.maxBytes } };
      const headerWire = JSON.stringify(rawHeader), reply = await raw.runtimeStoreCommand(headerWire);
      for (const invalidWire of [headerWire.replace('"owner":', '"authorized":true,"owner":'), headerWire.replace('"maxBytes":', '"maxBytes":1,"maxBytes":'), headerWire.replace('"reference":{', '"reference":{"scope":{},'), headerWire.replace('"nativeGeneration":', '"nativeGeneration":null,"nativeGeneration":')]) assert.equal(JSON.parse(await raw.runtimeStoreCommand(invalidWire)).code, "INVALID_REQUEST");
      for (const invalidReply of [reply.replace('"result":', '"result":null,"result":'), reply.replace('"reference":{', '"reference":{"authorized":true,')]) assert.deepEqual(await createRuntimeStore(() => invalidReply).readTerminalSourceHeader(request), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
      const boundWire = JSON.stringify({ ...rawHeader, command: { operation: "read_terminal_source_bound", scope: scoped.scope, owner, header, maxBytes: scoped.maxBytes } });
      const staleWire = JSON.parse(boundWire);
      if (header.container.kind === "accepted") staleWire.command.header.container.header.target.owner.engineId = "stale";
      else if (header.container.kind === "historical_event") staleWire.command.header.container.header.native.entryId = "stale";
      else staleWire.command.header.container.descriptor.sourceFormat = "stale";
      assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(staleWire))).code, "READ_BINDING_MISMATCH");
      const boundReply = JSON.parse(await raw.runtimeStoreCommand(boundWire)); boundReply.result.body += "tamper";
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(boundReply)).readTerminalSourceBound(bodyRequest), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
      assert.deepEqual(await store.readTerminalSourceBound({ ...bodyRequest, maxBytes: 1 }), { wireVersion: 3, status: "error", code: "TOO_LARGE" });
      assert.deepEqual(await store.readTerminalSourceHeader({ ...request, maxBytes: 1 }), { wireVersion: 3, status: "error", code: "TOO_LARGE" });
      assert.deepEqual(await store.readTerminalSourceHeader({ ...request, owner: { ...owner, sessionId: "foreign" } }), { wireVersion: 3, status: "error", code: "INVALID_REQUEST" });
      assert.deepEqual(await store.readTerminalSourceHeader({ ...request, scope: f.scope }), edge.reference.scope.nativeGeneration === null ? { wireVersion: 3, status: "error", code: "INVALID_REQUEST" } : await store.readTerminalSourceHeader(request));
      if (edge.reference.origin.kind !== "accepted") {
        const absent = { ...edge.reference, origin: { ...edge.reference.origin, importId: "absent" } };
        assert.equal(ok(await store.readTerminalSourceHeader({ ...request, reference: absent })), null);
      }
      const foreign = structuredClone(rawHeader); foreign.command.owner.sessionId = "foreign";
      assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(foreign))).code, "READ_BINDING_MISMATCH");
      const stale = { ...header, reference: { ...header.reference, source: { ...header.reference.source, contentDigest: "0".repeat(64) } } };
      assert.equal((await store.readTerminalSourceBound({ ...bodyRequest, header: stale })).status, "error");
      const mutable = structuredClone(bodyRequest), captured = createRuntimeStore(async () => { await Promise.resolve(); return JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_terminal_source_bound", scope: scoped.scope, result: bound }); }).readTerminalSourceBound(mutable);
      mutable.owner.sessionId = "mutated"; mutable.header.reference.scope.sessionId = "mutated"; assert.equal((await captured).status, "ok");
      const ownerBody = ok(await store.readOwnerRecordBound({ ...f.scoped, header: h, upperRevision: snapshot.cut, maxBytes })); assert.ok(ownerBody); assert.equal(ownerBody.record.id, id);
    }
    assert.deepEqual(readFileSync(f.databasePath), before, "exact evidence reads do not write or advance progress");
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "exact-suffix", input: await f.page(), records: [record("future", { kind: "reflection", observationIds: ["exact-live"] })] }));
    assert.equal(ok(await store.readOwnerRecordHeader({ ...f.scoped, owner, recordId: "future", upperRevision: snapshot.cut, maxBytes: 1048576 })).header, null);
    const missing = { ...f.scoped, owner, recordId: "absent", upperRevision: snapshot.cut, maxBytes: 1048576 };
    for (const upperRevision of [undefined, null, "01", 1, "9223372036854775808"]) assert.deepEqual(await store.readOwnerRecordHeader({ ...missing, upperRevision } as any), { wireVersion: 3, status: "error", code: "INVALID_REQUEST" });
  } finally { f.clean(); }
});

test("owner maintenance store: comparison does not permit unexamined observation publication",async()=>{
  const f=await fixture(true);
  try {
    const input=await f.ready();ok(await f.store.commitInstalledObserver({...f.owned,batchId:"unexamined",input,records:["a","b"].map(id=>record(id,{kind:"observation",sources:[input.messages[0].binding.source]}))}));
    const view=await ownerView(f), attempt=ok(await f.store.beginOwnerMaintenance({...f.scoped,snapshot:view.snapshot,kind:"observation",attemptId:"unexamined",identity:maintenanceIdentity()}));
    const fullyRead=ok(await f.store.readOwnerMemberships({...f.scoped,owner:f.expected.owner,window:"1",cut:view.snapshot.cut,headers:view.snapshot.active.map(p=>p.header)}));
    const proposal:OwnerMaintenanceProposal={attempt,snapshot:view.snapshot,batchId:"unexamined",fullyRead,additions:[record("new",{kind:"consolidated_observation",observationIds:["a","b"]})],changes:[]};
    const compared=await native.compareOwnerMaintenance({...view,proposal,supportBodies:view.bodies,targetTokens:"1"});assert.equal(compared.status,"owner_compared");if(compared.status!=="owner_compared")assert.fail(JSON.stringify(compared));
    const before=readFileSync(f.databasePath);
    assert.deepEqual(await f.store.publishOwnerMaintenance({...f.scoped,proposal,expectedComparedDigest:compared.result.proposalDigest}),{wireVersion:3,status:"error",code:"UNEXAMINED_OBSERVATION"});
    assert.deepEqual(readFileSync(f.databasePath),before);
    assert.deepEqual(ok(await f.store.readOwnerMaintenanceAttempt({...f.scoped,owner:f.expected.owner,window:"1",kind:"observation",attemptId:attempt.id})),{attempt,outcome:"started",batchId:null});
  } finally { f.clean(); }
});
