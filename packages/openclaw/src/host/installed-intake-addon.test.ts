import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { createRuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { BackfillBoundary, BackfillSetup, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { descriptor, ownTurn } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, prepareInitialHistorySnapshot } from "./history-correspondence.ts";
import { createInitialHistorySnapshotAcquisition } from "./history-intake.ts";
import type { HistoryIntakeRequest } from "./history-intake.ts";
import { storeInitialHistorySnapshot } from "./history-intake-storage.ts";
import type { HistoryIntakeStorageCapability, HistoryIntakeStorageRequest } from "./history-intake-storage.ts";
const addon = fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url));
const raw = createRequire(import.meta.url)(addon) as { runtimeStoreCommand(s: string): Promise<string> };
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const setup: BackfillSetup = { setupId: "initial", profileId: "synthetic", configId: "config", sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: "-9223372036854775808" };
async function fixture(live = false) {
  const dir = mkdtempSync(join(tmpdir(), "om-installed-intake-")), databasePath = join(dir, "memory.sqlite");
  const store = loadNativeBinding(addon).runtimeStore;
  const locator = { hostNamespace: "synthetic", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
  const accepted = await store.acquire({ databasePath, locator, nativeGeneration: "captured-generation" });
  assert.equal(accepted.status, "ok"); if (accepted.status !== "ok") assert.fail();
  const scope = accepted.scope, ownerBinding = ok(await store.readMemoryOwnerBinding({ databasePath, scope }));
  const message = { role: "user", content: "synthetic activation" };
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration,
    storePath: "/synthetic/logical.sqlite", entryId: "admission", rawSeq: 900, effectiveParentId: "old-19", activeMessagePosition: 800 };
  const turn = ownTurn({ advancementKey: "first", admission: { ...anchor, logicalTurnId: "turn", role: "user" }, terminal: anchor,
    sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: [message] });
  const capture = { databasePath, scope, expected: ownerBinding, setup, target: descriptor(turn, scope.nativeStoreId), captureFormat: "delivered-messages-json-v1" as const, messagesJson: turn.messagesJson };
  let boundary: BackfillBoundary | null;
  if (live) { assert.equal(ok(await store.captureTurnInstalledLive(capture)).recordedRevision, "1"); boundary = null; }
  else {
    const result = ok(await store.captureTurnWithBackfill(capture)); assert.equal(result.capture.outcome, "committed");
    if (result.setup.status !== "bound") assert.fail(); boundary = result.setup.boundary;
    assert.equal(result.setup.proposedSetupMatches, true);
    const duplicate = ok(await store.captureTurnWithBackfill({ ...capture, setup: { ...setup, configId: "changed" } }));
    assert.equal(duplicate.capture.outcome, "duplicate"); assert.equal(duplicate.setup.status, "bound");
    if (duplicate.setup.status !== "bound") assert.fail(); assert.equal(duplicate.setup.proposedSetupMatches, false); assert.deepEqual(duplicate.setup.boundary, boundary);
  }
  const history = await store.acquire({ databasePath, locator, nativeGeneration: null });
  if (history.status !== "ok") assert.fail();
  const historicalScope = history.scope, scoped = { databasePath, scope: historicalScope }, owned = { ...scoped, expected: ownerBinding };
  assert.deepEqual(ok(await store.readMemoryOwnerBinding(scoped)), ownerBinding);
  assert.deepEqual(ok(await store.readBackfillBoundary(owned)), boundary);
  const inventory = [...Array.from({ length: 20 }, (_, i) => ({ type: "message", id: `old-${i}`, parentId: i ? `old-${i - 1}` : null,
    timestamp: i, message: { role: "user", content: `synthetic retained ${i}` } })), { type: "message", id: "admission", parentId: "old-19", timestamp: 30, message }];
  const source: HistoryIntakeRequest = { locator: { agentId: locator.agentId, sessionKey: locator.sessionKey, sessionId: locator.sessionId, storePath: anchor.storePath },
    physicalStore: { stateRoot: "/synthetic/state", agentId: locator.agentId, nativeStoreId: locator.nativeStoreId }, captureScope: scope, historicalScope,
    capture: { recordedRevision: "1", target: capture.target, captureFormat: capture.captureFormat, messagesJson: capture.messagesJson }, windowId: ownerBinding.activeWindow,
    configurationRevision: "a".repeat(64), hostProfile: "openclaw-2026.11.5", sourceFormat: setup.sourceFormat, importId: boundary?.importId ?? "no-history", limits: HISTORY_INTAKE_LIMITS };
  const state = { reads: 0, loads: 0, closed: false };
  const assertLive = () => { if (state.closed) throw Error("closed"); };
  // Synthetic invocation-local capability, not a production SessionAccess grant.
  const capability: HistoryIntakeStorageCapability = { assertLive, async checkCurrent() { assertLive(); }, async guard(_b, effect) { return effect(); } };
  const acquire = () => createInitialHistorySnapshotAcquisition(source, { assertLive, async checkCurrent() { assertLive(); }, async guard(_b, read) { return read(); } }, undefined, async () => {
    state.loads++; return { async loadTranscriptEvents() { state.reads++; return inventory; } };
  });
  const request: HistoryIntakeStorageRequest = { databasePath, ownerBinding, boundary: boundary!, expected: null, extent: null };
  const run = (runtime: RuntimeStore = store, input = request) => storeInitialHistorySnapshot(input, acquire(), runtime, capability);
  return { dir, databasePath, store, scoped, owned, scope, source, capture, boundary, ownerBinding, inventory, state, request, acquire, capability, run, clean() { rmSync(dir, { recursive: true, force: true }); } };
}

test("actual addon: first lazy capture-to-prefix association, interrupted partial, suffix growth and sealed restart without loads", async () => {
  const f = await fixture();
  try {
    const info = loadNativeBinding(addon).getBindingInfo(); assert.equal(info.apiVersion, 36); assert.equal(info.storeSchemaVersion, 23); assert.equal(info.runtimeStoreWireVersion, 3);
    assert.equal(ok(await f.store.readBackfillImport(f.owned)), null);
    const interrupted: RuntimeStore = { ...f.store, async appendHistoricalEntries(r) { const result = await f.store.appendHistoricalEntries(r); f.state.closed = true; return result; } };
    await assert.rejects(f.run(interrupted), /^Error: OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE$/);
    const partial = ok(await f.store.readBackfillImport(f.owned)); assert.ok(partial); assert.equal(partial.storage.storedEventCount, "16"); assert.equal(partial.storage.sealed, false);
    assert.equal(f.state.reads, 1); assert.equal(f.state.loads, 1);
    f.state.closed = false;
    f.inventory.push({ type: "message", id: "live-suffix", parentId: "admission", timestamp: 31, message: { role: "user", content: "not history" } });
    const reopened = loadNativeBinding(addon).runtimeStore;
    const result = await f.run(reopened); assert.equal(result.metadata.storedEventCount, "20"); assert.equal(result.metadata.sealed, true); assert.equal(f.state.reads, 2);
    const saved = ok(await reopened.readBackfillImport(f.owned)); assert.ok(saved); assert.deepEqual(saved.originalRead, partial.originalRead); assert.deepEqual(saved.prefix, partial.prefix);
    assert.notEqual(saved.boundary.captureScope.nativeGeneration, saved.storage.descriptor.scope.nativeGeneration);
    const priorBytes = readFileSync(f.databasePath);
    const restarted = await f.run(loadNativeBinding(addon).runtimeStore); assert.deepEqual(restarted, result); assert.equal(f.state.reads, 2); assert.equal(f.state.loads, 2); assert.deepEqual(readFileSync(f.databasePath), priorBytes);
    // Installed destination is not downgraded by legacy append/seal commands.
    const db = new DatabaseSync(f.databasePath); try { assert.equal(db.prepare("SELECT destination FROM historical_import_origins").get()!.destination, 1); } finally { db.close(); }
  } finally { f.clean(); }
});

test("actual addon: a racing successful binder preserves original diagnostics and partial/sealed progress after fresh suffix validation", async () => {
  for (const sealed of [false, true]) {
    const f = await fixture();
    try {
      const p = prepareInitialHistorySnapshot({ events: f.inventory, captureScope: f.scope, historicalScope: f.scoped.scope, target: f.capture.target,
        firstDeliveredMessage: f.inventory[20].message, importId: f.boundary!.importId, limits: HISTORY_INTAKE_LIMITS });
      if (p.status !== "prepared") assert.fail();
      const described = { ...f.scoped, descriptor: p.descriptor };
      const initial = ok(await f.store.bindBackfillImport({ ...f.owned, boundary: f.boundary!, descriptor: p.descriptor,
        prefix: { endOrdinalExclusive: String(p.extent.endOrdinalExclusive), boundaryEntryId: p.extent.boundaryEntryId, prefixEncodedBytes: String(p.extent.prefixEncodedBytes) },
        originalRead: { retainedEventCount: String(p.extent.retainedEventCount), retainedEncodedBytes: String(p.extent.retainedEncodedBytes) } }));
      for (const chunk of sealed ? p.chunks : p.chunks.slice(0, 1)) ok(await f.store.appendHistoricalEntries({ ...described, ...chunk }));
      if (sealed) ok(await f.store.sealHistoricalImport(described));
      f.inventory.push({ type: "message", id: "later", parentId: "admission", timestamp: 31, message: { role: "user", content: "new suffix" } });
      let reads = 0, binds = 0;
      const racing: RuntimeStore = { ...f.store,
        async readBackfillImport(r) { return reads++ === 0 ? { wireVersion: 3, status: "ok", scope: r.scope, result: null } : f.store.readBackfillImport(r); },
        async bindBackfillImport(r) { binds++; const result = await f.store.bindBackfillImport(r); assert.equal(ok(result).outcome, "duplicate"); return result; } };
      const result = await f.run(racing); assert.equal(result.status, "sealed"); assert.equal(f.state.reads, 1); assert.equal(binds, 1);
      const saved = ok(await f.store.readBackfillImport(f.owned)); assert.ok(saved); assert.deepEqual(saved.originalRead, initial.binding.originalRead); assert.equal(saved.storage.storedEventCount, "20");
    } finally { f.clean(); }
  }
});

test("actual addon: live-only startup leaves both historical boundary and association absent", async () => {
  const f = await fixture(true);
  try {
    assert.equal(ok(await f.store.readBackfillImport(f.owned)), null); assert.equal(ok(await f.store.readBackfillBoundary(f.owned)), null); assert.equal(f.state.reads, 0);
    const result = ok(await f.store.captureTurnWithBackfill(f.capture));
    assert.equal(result.capture.outcome, "duplicate"); assert.deepEqual(result.setup, { status: "unavailable", reason: "prior_examination_or_results" });
  }
  finally { f.clean(); }
});

test("actual addon: matching unattached pilot refuses, foreign owners/scopes refuse without acquisition", async () => {
  const f = await fixture();
  try {
    const prepared = prepareInitialHistorySnapshot({ events: f.inventory, captureScope: f.scope, historicalScope: f.scoped.scope, target: f.capture.target,
      firstDeliveredMessage: f.inventory[20].message, importId: f.boundary!.importId, limits: HISTORY_INTAKE_LIMITS });
    if (prepared.status !== "prepared") assert.fail();
    ok(await f.store.beginHistoricalImport({ ...f.scoped, descriptor: prepared.descriptor }));
    await assert.rejects(f.run(), /^Error: OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE$/); assert.equal(f.state.reads, 1); assert.equal(ok(await f.store.readBackfillImport(f.owned)), null);
    const before = readFileSync(f.databasePath);
    assert.equal((await f.store.readBackfillImport({ ...f.owned, expected: { ...f.ownerBinding, owner: { ...f.ownerBinding.owner, sessionId: "foreign" } } })).status, "error");
    assert.equal((await f.store.readMemoryOwnerBinding({ ...f.scoped, scope: { ...f.scoped.scope, nativeGeneration: "not-acquired" } })).status, "error");
    await assert.rejects(f.run(f.store, { ...f.request, boundary: { ...f.boundary!, target: { ...f.boundary!.target, advancementId: "foreign" } } }), /^Error: OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE$/);
    assert.equal(f.state.reads, 1); assert.deepEqual(readFileSync(f.databasePath), before);
    // Older actual schemas refuse; never migrate or relabel an existing DB.
    const db = new DatabaseSync(f.databasePath); db.exec("PRAGMA user_version=15"); db.close();
    const old = readFileSync(f.databasePath); assert.deepEqual(await f.store.readBackfillImport(f.owned), { wireVersion: 3, status: "error", code: "UNSUPPORTED_SCHEMA" }); assert.deepEqual(readFileSync(f.databasePath), old);
  } finally { f.clean(); }
});

test("installed wire: strict native input and request-bound TS replies reject extra fields, splicing, lossy coordinates and old wire", async () => {
  const f = await fixture();
  try {
    const command = { operation: "read_backfill_boundary", scope: f.scoped.scope, expected: f.ownerBinding };
    const envelope = { wireVersion: 3, databasePath: f.databasePath, command };
    const valid = JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(envelope)));
    for (const change of [(r: any) => { r.wireVersion = 2; }, (r: any) => { r.operation = "read_backfill_import"; }, (r: any) => { r.result.captureScope.sessionId = "foreign"; },
      (r: any) => { r.result.owner.pluginScopeEpoch = "foreign"; }, (r: any) => { r.result.window = "2"; }, (r: any) => { r.result.recordedRevision = 1; },
      (r: any) => { r.result.setup.lookbackCutoffMs = "-0"; }, (r: any) => { r.result.messagesJson = "private"; }]) {
      const reply = structuredClone(valid); change(reply);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(reply)).readBackfillBoundary(f.owned), { wireVersion: 3, status: "error", code: "INVALID_REPLY" });
    }
    for (const change of [(r: any) => { r.command.expected.activeWindow = 1; }, (r: any) => { r.command.expected.owner.extra = true; }, (r: any) => { delete r.command.scope.nativeGeneration; }]) {
      const request = structuredClone(envelope); change(request); assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(request))).code, "INVALID_REQUEST");
    }
    assert.equal(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ ...envelope, wireVersion: 2 }))).code, "INCOMPATIBLE_WIRE");
    const next = await f.store.acquire({ databasePath: f.databasePath, locator: { hostNamespace: f.scope.hostNamespace, agentId: f.scope.agentId,
      nativeStoreId: f.scope.nativeStoreId, sessionKey: f.scope.sessionKey, sessionId: f.scope.sessionId }, nativeGeneration: "next" });
    if (next.status !== "ok") assert.fail();
    const target = { ...f.capture.target, admission: { ...f.capture.target.admission, anchor: { ...f.capture.target.admission.anchor, nativeGeneration: "next" } }, terminal: { ...f.capture.target.terminal, nativeGeneration: "next" } };
    const later = ok(await f.store.captureTurnWithBackfill({ ...f.capture, scope: next.scope, target }));
    assert.equal(later.capture.recordedRevision, "1"); assert.equal(later.setup.status, "bound");
    if (later.setup.status !== "bound") assert.fail(); assert.deepEqual(later.setup.boundary, f.boundary);
  } finally { f.clean(); }
});
