import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { createRuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { HistoricalDescriptor, HistoricalImportStatus, BackfillBoundary } from "@efpiva/observational-memory/runtime-store";
import { descriptor, ownTurn } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, prepareInitialHistorySnapshot } from "./history-correspondence.ts";
import type { HistoryIntakeLimits } from "./history-correspondence.ts";
import { createInitialHistorySnapshotAcquisition, historyAcquisitionBinding } from "./history-intake.ts";
import type { HistoryIntakeRequest, NativeHistoryContainerCapability, PreparedSnapshot } from "./history-intake.ts";
import { storeInitialHistorySnapshot } from "./history-intake-storage.ts";
import type { HistoryIntakeStorageBinding, HistoryIntakeStorageCapability } from "./history-intake-storage.ts";

const unavailable = /^Error: OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE$/;
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(yes => { resolve = yes; });
  return { promise, resolve };
}
function fixture(limits: Partial<HistoryIntakeLimits> = {}) {
  const scope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "source", nativeStoreId: "/synthetic/native.sqlite",
    sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
  const message = { role: "user", content: "activation" };
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration,
    storePath: "/synthetic/logical.sqlite", entryId: "admission", rawSeq: 900, effectiveParentId: "irrelevant", activeMessagePosition: 800 };
  const turn = ownTurn({ advancementKey: "delivery", admission: { ...anchor, logicalTurnId: "turn", role: "user" }, terminal: anchor,
    sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: [message] });
  const sourceRequest: HistoryIntakeRequest = { locator: { agentId: scope.agentId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, storePath: anchor.storePath },
    physicalStore: { stateRoot: "/synthetic/state", agentId: scope.agentId, nativeStoreId: scope.nativeStoreId },
    captureScope: scope, historicalScope: { ...scope, nativeGeneration: null },
    capture: { recordedRevision: "2", target: descriptor(turn, scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: turn.messagesJson },
    windowId: "1", configurationRevision: "a".repeat(64), hostProfile: "openclaw-2026.11.5",
    sourceFormat: "openclaw-2026.11.5/retained-events-v1", importId: "initial-history", limits: { ...HISTORY_INTAKE_LIMITS, ...limits } };
  const events = Array.from({ length: 20 }, (_, i) => ({ type: "message", id: `old-${i}`, parentId: i ? `old-${i - 1}` : null,
    timestamp: i, message: { role: "user", content: `earlier café 漢字 ${i}` } }));
  const inventory = [...events, { type: "message", id: "admission", parentId: "old-19", timestamp: 30, message }];
  const snapshot = prepareInitialHistorySnapshot({ events: inventory, captureScope: scope, historicalScope: sourceRequest.historicalScope,
    target: sourceRequest.capture.target, firstDeliveredMessage: message, importId: sourceRequest.importId, limits: sourceRequest.limits });
  if (snapshot.status !== "prepared") assert.fail(snapshot.code);
  const { nativeGeneration: _generation, ...owner } = scope;
  const ownerBinding = { owner, activeWindow: "1" };
  const boundary: BackfillBoundary = { owner, window: "1", captureScope: scope, recordedRevision: sourceRequest.capture.recordedRevision,
    target: sourceRequest.capture.target, captureFormat: sourceRequest.capture.captureFormat, importId: sourceRequest.importId,
    setup: { setupId: "setup", profileId: "profile", configId: "config", sourceFormat: sourceRequest.sourceFormat, lookbackCutoffMs: null } };
  const request = { databasePath: "/synthetic/om.sqlite", ownerBinding, boundary, expected: snapshot.descriptor, extent: snapshot.extent };
  const authority = new AsyncLocalStorage<HistoryIntakeStorageBinding>();
  const sourceAuthority = new AsyncLocalStorage<boolean>();
  const state = { closed: false, denied: false, reads: 0, loads: 0, checks: [] as HistoryIntakeStorageBinding[],
    calls: [] as { operation: string; start?: number; count?: number }[], metadata: null as HistoricalImportStatus | null,
    entries: [] as { rawJson: string; native: unknown }[], afterNative: (_operation: string) => {},
    override: (_operation: string, _result: unknown): unknown => undefined,
    sourceResult: async (): Promise<unknown> => inventory,
    delay: undefined as undefined | ((operation: string) => Promise<void>),
    owner: undefined as undefined | Omit<HistoryIntakeStorageBinding, "operation" | "range"> };
  const sourceCap: NativeHistoryContainerCapability = {
    assertLive() { if (state.closed) throw Error("closed"); },
    async checkCurrent(binding) { this.assertLive(); assert.deepEqual(binding, state.owner?.source); },
    async guard(binding, read) { await this.checkCurrent(binding); return sourceAuthority.run(true, async () => {
      const result = await read(); await this.checkCurrent(binding); return result;
    }); },
  };
  const acquire = (prepared?: PreparedSnapshot) => createInitialHistorySnapshotAcquisition(sourceRequest, sourceCap, prepared, async () => {
    ++state.loads;
    return { async loadTranscriptEvents() { assert.equal(sourceAuthority.getStore(), true); ++state.reads; return state.sourceResult(); } };
  });
  const initialAcquisition = acquire(snapshot);
  state.owner = structuredClone({ ...request, source: historyAcquisitionBinding(initialAcquisition) });
  const cap: HistoryIntakeStorageCapability = {
    assertLive(binding) { assert.equal(this, cap); if (state.closed) throw Error("private closure");
      // Synthetic synchronous config/lifecycle fence. No production authorization.
      assert.deepEqual(binding.source.configurationRevision, state.owner?.source.configurationRevision);
    },
    async checkCurrent(binding) {
      assert.equal(this, cap); this.assertLive(binding); if (state.denied) throw Error("private denied");
      const { operation: _op, range: _range, ...bound } = binding;
      assert.deepEqual(bound, state.owner); state.checks.push(binding);
    },
    async guard(binding, effect) {
      await this.checkCurrent(binding);
      return authority.run(binding, async () => { const result = await effect(); await this.checkCurrent(binding); return result; });
    },
  };
  function metadata(): HistoricalImportStatus {
    assert.ok(state.metadata); return { ...state.metadata, storedEventCount: String(state.entries.length),
      storedEncodedBytes: String(state.entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
  }
  // The actual TS wire consumer, with only the native command replaced. This stub is NOT
  // native evidence. It models exact duplicate comparison, partial-overlap refusal and seal.
  const store = createRuntimeStore(async json => {
    const { databasePath, command: c } = JSON.parse(json), b = authority.getStore();
    assert.ok(b); assert.equal(databasePath, request.databasePath); assert.deepEqual(c.scope, request.expected.scope);
    const operation = c.operation as string;
    if (operation === "read_backfill_boundary") return JSON.stringify({ wireVersion: 3, status: "ok", operation, scope: c.scope, result: boundary });
    const expectedOperation = operation === "read_backfill_import" ? "lookup" : operation === "bind_backfill_import" ? "begin"
      : operation === "seal_historical_import" ? "seal" : b.operation;
    assert.equal(b.operation, expectedOperation);
    state.calls.push({ operation, ...(operation === "append_historical_entries" ? { start: Number(c.startOrdinal), count: c.entries.length } : {}) });
    let result: unknown;
    const association = () => ({ boundary, prefix: { endOrdinalExclusive: String(snapshot.extent.endOrdinalExclusive), boundaryEntryId: snapshot.extent.boundaryEntryId,
      prefixEncodedBytes: String(snapshot.extent.prefixEncodedBytes) }, originalRead: { retainedEventCount: String(snapshot.extent.retainedEventCount), retainedEncodedBytes: String(snapshot.extent.retainedEncodedBytes) }, storage: metadata() });
    if (operation === "read_backfill_import") result = state.metadata ? association() : null;
    else if (operation === "bind_backfill_import") {
      if (state.metadata) result = { outcome: "duplicate" };
      else { state.metadata = { descriptor: c.descriptor, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" },
        storedEventCount: "0", storedEncodedBytes: "0", sealed: false }; result = { outcome: "stored", binding: association() }; }
    } else if (operation === "append_historical_entries") {
      assert.ok(state.metadata); assert.deepEqual(c.descriptor, state.metadata.descriptor);
      const start = Number(c.startOrdinal), end = start + c.entries.length;
      assert.equal(b.range?.startOrdinal, c.startOrdinal); assert.equal(b.range?.eventCount, c.entries.length);
      assert.equal(b.range?.encodedBytes, c.entries.reduce((n: number, e: { rawJson: string }) => n + Buffer.byteLength(e.rawJson), 0));
      assert.ok(end <= state.entries.length || start === state.entries.length, "no partially overlapping append");
      if (start < state.entries.length) {
        assert.equal(b.operation, "verify_prefix");
        if (JSON.stringify(state.entries.slice(start, end)) !== JSON.stringify(c.entries)) {
          return JSON.stringify({ wireVersion: 3, status: "error", code: "CAPTURE_CONFLICT" });
        }
        result = { outcome: "duplicate" };
      } else {
        assert.equal(b.operation, "append"); state.entries.push(...c.entries); result = { outcome: "stored" };
      }
    } else if (operation === "seal_historical_import") {
      assert.ok(state.metadata); const hash = createHash("sha256");
      for (const e of state.entries) hash.update(e.rawJson).update("\n");
      assert.equal(hash.digest("hex"), state.metadata.descriptor.snapshotDigest);
      assert.equal(String(state.entries.length), state.metadata.descriptor.expectedEventCount);
      assert.equal(metadata().storedEncodedBytes, state.metadata.descriptor.expectedEncodedBytes);
      result = { outcome: state.metadata.sealed ? "duplicate" : "stored" }; state.metadata = { ...state.metadata, sealed: true };
    } else assert.fail(operation);
    if (state.delay) await state.delay(operation);
    state.afterNative(operation);
    const replaced = state.override(operation, result);
    return JSON.stringify({ wireVersion: 3, status: "ok", operation, scope: c.scope, result: replaced === undefined ? result : replaced });
  });
  const run = (acquisition = initialAcquisition, capability = cap) => storeInitialHistorySnapshot(request, acquisition, store, capability);
  return { request, snapshot, sourceRequest, inventory, state, cap, sourceCap, store, acquire, run, authority, initialAcquisition };
}
function regroup(snapshot: PreparedSnapshot, first: number): PreparedSnapshot {
  const entries = snapshot.chunks.flatMap(c => c.entries);
  const chunks = [{ startOrdinal: "0", entries: entries.slice(0, first) }];
  for (let i = first; i < entries.length; i += 16) chunks.push({ startOrdinal: String(i), entries: entries.slice(i, i + 16) });
  return { ...snapshot, chunks };
}
function seed(f: ReturnType<typeof fixture>, count: number) {
  f.state.metadata = { descriptor: structuredClone(f.request.expected), origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" },
    storedEventCount: String(count), storedEncodedBytes: "0", sealed: false };
  f.state.entries = structuredClone(f.snapshot.chunks.flatMap(c => c.entries).slice(0, count));
}

test("fresh service reuses prepared snapshot; later sealed reopen reads metadata only and never acquires or writes", async () => {
  const f = fixture(), result = await f.run();
  assert.equal(result.status, "sealed"); assert.equal(result.metadata.sealed, true);
  assert.deepEqual(result.metadata.descriptor, f.request.expected); assert.equal(f.state.entries.length, 20);
  assert.equal(f.state.loads, 0); assert.equal(f.state.reads, 0);
  assert.deepEqual(f.state.calls.map(c => c.operation), ["read_backfill_import", "bind_backfill_import", "read_backfill_import", "append_historical_entries",
    "append_historical_entries", "seal_historical_import", "read_backfill_import"]);
  assert.ok(!JSON.stringify(result).includes("earlier"));
  f.state.calls = []; f.state.sourceResult = async () => { assert.fail("sealed source read"); };
  assert.deepEqual(await f.run(f.acquire()), result);
  assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]); assert.equal(f.state.loads, 0);
});

test("sealed metadata is fenced again after the supervised lookup awaits unwrap", async () => {
  const f = fixture(); seed(f, 20); f.state.metadata = { ...f.state.metadata!, sealed: true };
  const check = f.cap.checkCurrent.bind(f.cap); let checks = 0;
  f.cap.checkCurrent = async binding => {
    await check(binding);
    // Revoke after run's post-settlement fence, while status() is still unwrapping.
    if (++checks === 4) queueMicrotask(() => queueMicrotask(() => { f.state.closed = true; }));
  };
  await assert.rejects(f.run(), unavailable); assert.equal(f.state.closed, true);
  assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]); assert.equal(f.state.reads, 0);
});

test("fresh -> interrupted issued append -> new invocation reacquires and resumes via exact split duplicate verification", async () => {
  const f = fixture();
  f.state.afterNative = op => { if (op === "append_historical_entries") f.state.closed = true; };
  await assert.rejects(f.run(f.acquire(regroup(f.snapshot, 3))), unavailable);
  assert.equal(f.state.entries.length, 3); assert.equal(f.state.metadata?.sealed, false);
  f.state.closed = false; f.state.afterNative = () => {}; f.state.calls = [];
  f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31,
    message: { role: "user", content: "a later live turn" } });
  const result = await f.run(f.acquire());
  assert.equal(result.status, "sealed"); assert.equal(f.state.reads, 1);
  assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" },
    { operation: "append_historical_entries", start: 0, count: 3 },
    { operation: "append_historical_entries", start: 3, count: 13 },
    { operation: "append_historical_entries", start: 16, count: 4 },
    { operation: "seal_historical_import" }, { operation: "read_backfill_import" }]);
});

test("INTAKE-RESUME-001: saved prefix resumes with a validated newer live suffix, without adopting it", async () => {
  const f = fixture(); seed(f, 3);
  f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31,
    message: { role: "user", content: "a later live turn" } });
  const refreshed = prepareInitialHistorySnapshot({ events: f.inventory, captureScope: f.sourceRequest.captureScope,
    historicalScope: f.sourceRequest.historicalScope, target: f.sourceRequest.capture.target,
    firstDeliveredMessage: f.inventory[20].message, importId: f.sourceRequest.importId, limits: f.sourceRequest.limits });
  if (refreshed.status !== "prepared") assert.fail(refreshed.code);
  assert.deepEqual(refreshed.descriptor, f.snapshot.descriptor); assert.deepEqual(refreshed.chunks, f.snapshot.chunks);
  assert.equal(f.snapshot.extent.retainedEventCount, 21); assert.equal(refreshed.extent.retainedEventCount, 22);
  assert.ok(refreshed.extent.retainedEncodedBytes > f.snapshot.extent.retainedEncodedBytes);
  const result = await f.run(f.acquire());
  assert.equal(result.status, "sealed"); assert.deepEqual(result.metadata.descriptor, f.snapshot.descriptor);
  assert.equal(result.metadata.storedEventCount, "20"); assert.equal(f.state.reads, 1);
  assert.deepEqual(f.state.entries, f.snapshot.chunks.flatMap(c => c.entries));
  assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" },
    { operation: "append_historical_entries", start: 0, count: 3 },
    { operation: "append_historical_entries", start: 3, count: 13 },
    { operation: "append_historical_entries", start: 16, count: 4 },
    { operation: "seal_historical_import" }, { operation: "read_backfill_import" }]);
});

test("INTAKE-RESUME-001: a supplied preparation cannot assert newer full-read diagnostics", async () => {
  for (const kind of ["invented-diagnostics", "read-then-supplied"] as const) {
    const f = fixture(); seed(f, 3);
    f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31,
      message: { role: "user", content: "a later live turn" } });
    let supplied: PreparedSnapshot;
    if (kind === "read-then-supplied") supplied = await f.acquire()();
    else {
      supplied = structuredClone(f.snapshot);
      (supplied.extent as any).retainedEventCount++; (supplied.extent as any).retainedEncodedBytes++;
    }
    assert.deepEqual(supplied.descriptor, f.snapshot.descriptor); assert.deepEqual(supplied.chunks, f.snapshot.chunks);
    // Passing a prepared object always means original reuse. Neither invented diagnostics
    // nor a transferred read result can opt into the storage-owned fresh-read branch.
    await assert.rejects(f.run(f.acquire(supplied)), unavailable);
    assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]);
    assert.equal(f.state.reads, kind === "read-then-supplied" ? 1 : 0); assert.equal(f.state.entries.length, 3);
  }
});

test("INTAKE-RESUME-001: newer reads still refuse malformed/oversize suffixes, changed prefix and mismatched admission", async () => {
  const originalBytes = fixture().snapshot.extent.retainedEncodedBytes;
  for (const mode of ["parent", "duplicate-id", "unsupported", "event-cap", "byte-cap", "single-event-cap", "prefix", "admission"] as const) {
    const f = fixture(mode === "event-cap" ? { maxEvents: 21 } : mode === "byte-cap" ? { maxEncodedBytes: originalBytes }
      : mode === "single-event-cap" ? { maxEventBytes: 256 } : {});
    seed(f, 3);
    f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31,
      message: { role: "user", content: "a later live turn" } });
    const suffix = f.inventory.at(-1)!;
    if (mode === "parent") suffix.parentId = "old-19";
    if (mode === "duplicate-id") suffix.id = "old-0";
    if (mode === "unsupported") suffix.type = "unrecognized";
    if (mode === "single-event-cap") suffix.message.content = "x".repeat(256);
    if (mode === "prefix") f.inventory[0].message.content = "changed retained prefix";
    if (mode === "admission") f.inventory[20].message.content = "changed admission message";
    await assert.rejects(f.run(f.acquire()), unavailable);
    assert.equal(f.state.reads, 1, mode); assert.equal(f.state.metadata?.sealed, false, mode);
    assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }], mode);
    assert.deepEqual(f.state.entries, f.snapshot.chunks.flatMap(c => c.entries).slice(0, 3), mode);
  }
});

test("INTAKE-RESUME-001: a newer valid suffix never bypasses saved-prefix duplicate comparison", async () => {
  const f = fixture(); seed(f, 3);
  f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31,
    message: { role: "user", content: "a later live turn" } });
  (f.state.entries[2].native as any).timestamp = { kind: "unknown" };
  await assert.rejects(f.run(f.acquire()), unavailable);
  assert.equal(f.state.reads, 1); assert.equal(f.state.entries.length, 3); assert.equal(f.state.metadata?.sealed, false);
  assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" },
    { operation: "append_historical_entries", start: 0, count: 3 }]);
});

test("forged/changed snapshots and source bounds refuse before any mutation or suffix", async () => {
  for (const mutate of [
    (s: any) => { s.chunks[0].entries[0].rawJson = s.chunks[0].entries[0].rawJson.replace("earlier", "forged!"); },
    (s: any) => { s.chunks[0].entries[0].native.timestamp = { kind: "unknown" }; },
    (s: any) => { s.chunks[0].entries[0].native.entryId = "forged"; },
    (s: any) => { s.chunks[0].entries[0].native.parentEntryId = "forged"; },
    (s: any) => { s.chunks.reverse(); },
    (s: any) => { s.chunks[1].startOrdinal = "15"; },
    (s: any) => { s.chunks[0].entries.push(s.chunks[1].entries.shift()); },
    (s: any) => { s.chunks[1].entries[0].rawJson = " ".repeat(2 * 1024 * 1024); },
    (s: any) => { s.chunks = []; },
    (s: any) => { s.extent.retainedEncodedBytes++; },
    (s: any) => { s.extent.boundaryEntryId = "foreign"; },
    (s: any) => { s.descriptor.snapshotDigest = "0".repeat(64); },
    (s: any) => { s.descriptor.scope.nativeGeneration = "foreign"; },
    (s: any) => { s.descriptor.importId = "foreign"; },
    (s: any) => { s.descriptor.sourceFormat = "foreign"; },
  ]) {
    const f = fixture(); seed(f, 3); const snapshot = structuredClone(f.snapshot); mutate(snapshot);
    await assert.rejects(f.run(f.acquire(snapshot)), unavailable);
    assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]); assert.equal(f.state.entries.length, 3);
  }
  const f = fixture(); seed(f, 3); f.inventory[0].message.content = "changed retained prefix";
  await assert.rejects(f.run(f.acquire()), unavailable);
  assert.equal(f.state.reads, 1); assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]);
});

test("pre-existing descriptor mismatches refuse even when sealed, without reading source or writing", async () => {
  for (const mutate of [
    (d: HistoricalDescriptor) => { (d as any).snapshotDigest = "0".repeat(64); },
    (d: HistoricalDescriptor) => { (d as any).sourceFormat = "foreign"; },
    (d: HistoricalDescriptor) => { (d as any).importId = "foreign"; },
    (d: HistoricalDescriptor) => { d.scope.nativeGeneration = "foreign"; },
  ]) for (const sealed of [false, true]) {
    const f = fixture(); seed(f, sealed ? 20 : 3); f.state.metadata = { ...f.state.metadata!, sealed };
    mutate(f.state.metadata!.descriptor);
    await assert.rejects(f.run(f.acquire()), unavailable);
    assert.equal(f.state.reads, 0); assert.equal(f.state.loads, 0);
    assert.deepEqual(f.state.calls, [{ operation: "read_backfill_import" }]);
  }
});

test("equal counts do not excuse changed stored raw bytes/native metadata or incorrect LF-framed prefix bytes", async () => {
  for (const count of [3, 19]) for (const mode of ["raw", "native", "bytes"] as const) {
    const f = fixture(); seed(f, count);
    if (mode === "raw") f.state.entries[count - 1].rawJson = f.state.entries[count - 1].rawJson.replace("earlier", "forged!");
    if (mode === "native") (f.state.entries[count - 1].native as any).timestamp = { kind: "unknown" };
    if (mode === "bytes") f.state.override = (op, r: any) => op === "read_backfill_import" ? { ...r, storage: { ...r.storage, storedEncodedBytes: String(Number(r.storage.storedEncodedBytes) - count) } } : undefined;
    await assert.rejects(f.run(), unavailable);
    assert.deepEqual(f.state.calls, mode === "bytes" ? [{ operation: "read_backfill_import" }]
      : count === 3 ? [{ operation: "read_backfill_import" }, { operation: "append_historical_entries", start: 0, count: 3 }]
        : [{ operation: "read_backfill_import" }, { operation: "append_historical_entries", start: 0, count: 16 },
          { operation: "append_historical_entries", start: 16, count: 3 }]);
    assert.equal(f.state.entries.length, count); assert.equal(f.state.metadata?.sealed, false);
  }
});

test("every native operation renews exact authority and refuses changed owner/boundary/database/config before suffix", async () => {
  for (const change of [
    (b: any) => { b.databasePath = "/foreign/om.sqlite"; },
    (b: any) => { b.source.physicalStore.nativeStoreId = "/foreign"; },
    (b: any) => { b.source.windowId = "foreign"; },
    (b: any) => { b.source.boundary.recordedRevision = "3"; },
    (b: any) => { b.source.configurationRevision = "b".repeat(64); },
    (b: any) => { b.expected.scope.lineageId = "foreign"; },
    (b: any) => { b.expected.importId = "foreign"; },
    (b: any) => { b.extent.retainedEventCount++; },
  ]) {
    const f = fixture(); seed(f, 3);
    f.state.afterNative = op => { if (op === "append_historical_entries") change(f.state.owner); };
    await assert.rejects(f.run(), unavailable);
    assert.equal(f.state.calls.length, 2); assert.equal(f.state.entries.length, 3);
  }
  for (const mode of ["missing", "denied", "issue-fence"] as const) {
    const f = fixture(); seed(f, 3);
    if (mode === "denied") f.state.denied = true;
    if (mode === "issue-fence") f.cap.guard = async (binding, issue) => {
      await f.cap.checkCurrent(binding); f.state.closed = true; return f.authority.run(binding, issue);
    };
    await assert.rejects(storeInitialHistorySnapshot(f.request, f.initialAcquisition, f.store, mode === "missing" ? undefined as any : f.cap), unavailable);
    assert.equal(f.state.calls.length, 0);
  }
  const f = fixture();
  await assert.rejects(storeInitialHistorySnapshot(f.request, (async () => f.snapshot) as any, f.store, f.cap), unavailable);
  assert.equal(f.state.calls.length, 0, "arbitrary raw acquisition callback is not the consumer-owned source");
});

test("unexpected receipts and uncertain write replies stop with no retry, next call or sealed success", async () => {
  for (const operation of ["bind_backfill_import", "append_historical_entries", "seal_historical_import"]) {
    for (const outcome of ["duplicate", "ambiguous", "native-failure"]) {
      const f = fixture(); f.state.override = (op, _r) => {
        if (op !== operation) return undefined;
        if (outcome === "native-failure") throw Error("uncertain after effect");
        return { outcome };
      };
      await assert.rejects(f.run(), unavailable);
      assert.equal(f.state.calls.at(-1)?.operation, operation);
      assert.equal(f.state.calls.filter(c => c.operation === operation).length, 1);
    }
  }
  const f = fixture(); seed(f, 3);
  f.state.override = (op, _r) => op === "append_historical_entries" ? { outcome: "stored" } : undefined;
  await assert.rejects(f.run(), unavailable); assert.equal(f.state.calls.length, 2); assert.equal(f.state.entries.length, 3);
  const g = fixture(); g.state.override = (op, r: any) => op === "read_backfill_import" && r?.storage.sealed ? { ...r, storage: { ...r.storage, sealed: false } } : undefined;
  await assert.rejects(g.run(), unavailable); assert.equal(g.state.metadata?.sealed, true, "failed readback never claims rollback");
});

test("first durable binding remains supervised through uncertain settlement and is not retried", async () => {
  const f = fixture(), started = deferred<void>(), native = deferred<void>(), revoke = deferred<void>(), exited = deferred<void>();
  f.state.delay = async op => { if (op === "bind_backfill_import") { started.resolve(); await native.promise; } };
  const guard = f.cap.guard.bind(f.cap);
  f.cap.guard = async (binding, issue) => {
    if (binding.operation !== "begin") return guard(binding, issue);
    const running = f.authority.run(binding, issue); void running.catch(() => {});
    await revoke.promise; exited.resolve(); throw Error("revoked before binding settled");
  };
  const pending = f.run(); let settled = false;
  void pending.then(() => { settled = true; }, () => { settled = true; });
  await started.promise; f.state.closed = true; revoke.resolve(); await exited.promise;
  await Promise.resolve(); assert.equal(settled, false); assert.ok(f.state.metadata); assert.equal(f.state.entries.length, 0);
  native.resolve(); await assert.rejects(pending, unavailable);
  assert.deepEqual(f.state.calls.map(c => c.operation), ["read_backfill_import", "bind_backfill_import"]);
});

test("closure and early guard revocation retain issued effect settlement, withhold results and make no new calls", async () => {
  for (const operation of ["append_historical_entries", "seal_historical_import"]) for (const mode of ["closure", "early-revocation"] as const) {
    const f = fixture(), started = deferred<void>(), native = deferred<void>(), revoke = deferred<void>(), guardExited = deferred<void>();
    f.state.delay = async op => { if (op === operation) { started.resolve(); await native.promise; } };
    if (mode === "early-revocation") {
      const normalGuard = f.cap.guard.bind(f.cap);
      f.cap.guard = async (binding, issue) => {
        if (binding.operation !== (operation === "append_historical_entries" ? "append" : "seal")) return normalGuard(binding, issue);
        const running = f.authority.run(binding, issue); void running.catch(() => {});
        await revoke.promise; guardExited.resolve(); throw Error("revoked before native settled");
      };
    }
    const pending = f.run(); let settled = false;
    void pending.then(() => { settled = true; }, () => { settled = true; });
    await started.promise; f.state.closed = true;
    if (mode === "early-revocation") { revoke.resolve(); await guardExited.promise; }
    await Promise.resolve(); assert.equal(settled, false);
    assert.equal(f.state.entries.length, operation === "append_historical_entries" ? 16 : 20, "issued write already took effect");
    native.resolve(); await assert.rejects(pending, unavailable);
    assert.equal(f.state.calls.length, operation === "append_historical_entries" ? 4 : 6);
    assert.equal(f.state.metadata?.sealed, operation === "seal_historical_import", "closure must not imply rollback or sealed success");
  }
});
