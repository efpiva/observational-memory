import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { createRuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { BackfillSetup, HistoricalDescriptor, HistoricalEntry, HistoricalObserverInput, MemoryRecord, ObserverInput, OwnerReflectorPage, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import { descriptor, ownTurn } from "./capture-data.ts";
const addon = fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url));
const native = loadNativeBinding(addon), raw = createRequire(import.meta.url)(addon) as { runtimeStoreCommand(s: string): Promise<string> };
const maxBytes = 2097152, sha = (s: string) => createHash("sha256").update(s).digest("hex");
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const setup: BackfillSetup = { setupId: "installed", profileId: "synthetic", configId: "config", sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: "5" };
function record(id: string, derivation: MemoryRecord["derivation"]): MemoryRecord { return { id, text: "synthetic checkpoint result", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", proposedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }, admittedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }, policyRevision: null, explanation: null }, derivation }; }
async function fixture(live = false, fragmented = false) {
  const dir = mkdtempSync(join(tmpdir(), "om-installed-stage-")), databasePath = join(dir, "memory.sqlite"), store = native.runtimeStore;
  const locator = { hostNamespace: "synthetic", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
  const a = await store.acquire({ databasePath, locator, nativeGeneration: "generation" }); if (a.status !== "ok") assert.fail();
  const scope = a.scope, scoped = { databasePath, scope }, expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
  function capture(n: number) {
    const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!, storePath: "/synthetic/logical.sqlite", entryId: `user-${n}`, rawSeq: 10 + n * 2, effectiveParentId: n ? `end-${n - 1}` : "old-2", activeMessagePosition: 10 + n * 2 };
    const turn = ownTurn({ advancementKey: `turn-${n}`, admission: { ...anchor, logicalTurnId: `turn-${n}`, role: "user" }, terminal: { ...anchor, entryId: `end-${n}`, rawSeq: anchor.rawSeq + 1, activeMessagePosition: anchor.activeMessagePosition + 1, effectiveParentId: anchor.entryId }, sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: [{ role: "user", content: `synthetic accepted ${n}` }] });
    return { ...owned, setup, target: descriptor(turn, scope.nativeStoreId), captureFormat: "delivered-messages-json-v1" as const, messagesJson: turn.messagesJson };
  }
  const first = capture(0), c = live ? ok(await store.captureTurnInstalledLive(first)) : ok(await store.captureTurnWithBackfill(first));
  let described: { databasePath: string; scope: typeof scope; expected: typeof expected; descriptor: HistoricalDescriptor } | null = null;
  if (!live) {
    assert.ok("setup" in c && c.setup.status === "bound"); if (!("setup" in c) || c.setup.status !== "bound") assert.fail(); const boundary = c.setup.boundary;
    const h = await store.acquire({ databasePath, locator, nativeGeneration: null }); if (h.status !== "ok") assert.fail();
    const entries = [
      { rawJson: '{"text":"too old"}', native: { entryId: "old-0", parentEntryId: null, timestamp: { kind: "unix_millis" as const, value: fragmented ? "10" : "1" } } },
      { rawJson: fragmented ? JSON.stringify({ text: "x".repeat(135000), context: "synthetic" }) : '{"text":"retained evidence"}', native: { entryId: "old-1", parentEntryId: "old-0", timestamp: { kind: "unix_millis" as const, value: "10" } } },
      { rawJson: '{"summary":"generated"}', native: { entryId: "old-2", parentEntryId: "old-1", timestamp: { kind: "unknown" as const } } },
    ];
    const d: HistoricalDescriptor = { scope: h.scope, importId: boundary.importId, sourceFormat: setup.sourceFormat, snapshotDigest: sha(entries.map(e => e.rawJson + "\n").join("")), expectedEventCount: "3", expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
    described = { databasePath, scope: h.scope, expected, descriptor: d };
    ok(await store.bindBackfillImport({ ...described, boundary, prefix: { endOrdinalExclusive: "3", boundaryEntryId: "user-0", prefixEncodedBytes: d.expectedEncodedBytes }, originalRead: { retainedEventCount: "4", retainedEncodedBytes: String(BigInt(d.expectedEncodedBytes) + 100n) } }));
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

test("actual addon: installed sealed history through shared Reflector then boundary, nonempty reflection and reopen", async () => {
  const f = await fixture();
  try {
    assert.deepEqual(ok(await f.store.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "pending_history" });
    const input = await f.historyInput("0", 3), history = record("history-observation", { kind: "observation", sources: [input.entries[1].source] });
    const dispositions = [{ ordinal: "0", disposition: { kind: "excluded" as const, reason: "before_lookback" as const } }, { ordinal: "1", disposition: { kind: "examined" as const } }, { ordinal: "2", disposition: { kind: "excluded" as const, reason: "generated_summary" as const } }];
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
    const q = await f.page(); assert.equal(q.headers.length, 1); assert.equal(q.headers[0].createdRevision, "3"); assert.equal(q.headers[0].owner.sessionId, p.headers[0].owner.sessionId);
    const body = ok(await f.store.readOwnerRecordBound({ ...f.scoped, header: q.headers[0], upperRevision: q.upperGraphRevision, maxBytes })); assert.deepEqual(body!.record, obs);
    ok(await f.store.commitOwnerReflector({ ...f.scoped, batchId: "reflect-live", input: q, records: [] }));
    const reopened = loadNativeBinding(addon).runtimeStore;
    assert.deepEqual(ok(await reopened.prepareInstalledObserver({ ...f.owned, maxBytes })), { status: "drained" });
    assert.equal(ok(await reopened.prepareOwnerReflector({ ...f.owned, limit: 64, maxBytes })).headers.length, 0);
    assert.equal(ok(await reopened.readOwnerReflectorProgress(f.owned)).revision, "2"); assert.equal(ok(await reopened.readInstalledObserverProgress(f.owned)).revision, "1");
    assert.deepEqual(ok(await reopened.commitInstalledHistoricalObserver(req)), { stageRevision: "1", cursor: { stage: "observer", nextOrdinal: "3", fragment: null }, recordIds: [history.id] });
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
