import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import type { ProjectionState, RuntimeScope } from "./runtime-store.ts";

const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const scoped = { databasePath: "/protected/memory.sqlite", scope };
function state(): ProjectionState {
  return {
    scope, checkpoint: { start: "9007199254740993", current: "9007199254740993" },
    observer: { stage: "observer", processingStart: "9007199254740993", revision: "0", cursor: { stage: "observer", capturedRevision: "9007199254740993" }, lastBatchId: null, lastBatchDigest: null, lastResult: null },
    reflector: { stage: "reflector", processingStart: "9007199254740993", revision: "0", cursor: { stage: "reflector", after: null }, lastBatchId: null, lastBatchDigest: null, lastResult: null },
    snapshot: { scope, processingStart: "9007199254740993", cut: "9007199254740993", viewVersion: "0", active: [] },
  };
}
const wire = (result: unknown) => JSON.stringify({ wireVersion: 2, status: "ok", operation: "read_projection_state", scope, result });
const invalid = { wireVersion: 2, status: "error", code: "INVALID_REPLY" };

test("projection consumer strictly binds scope, active window, frontier, cut, progress and lossless integers", async () => {
  const good = state();
  assert.deepEqual(await createRuntimeStore(() => wire(good)).readProjectionState(scoped), { wireVersion: 2, status: "ok", scope, result: good });
  const mutations: ((s: any) => void)[] = [
    s => { s.extra = true; }, s => { s.checkpoint.extra = true; },
    s => { s.checkpoint.start = 9007199254740992; }, s => { s.checkpoint.current = "09007199254740993"; },
    s => { s.checkpoint.current = "9223372036854775808"; }, s => { s.checkpoint.current = "0"; },
    s => { s.snapshot.processingStart = "0"; }, s => { s.observer.processingStart = "0"; }, s => { s.reflector.processingStart = "0"; },
    s => { s.observer.cursor.capturedRevision = "9007199254740994"; }, s => { s.observer.stage = "reflector"; },
    s => { s.snapshot.cut = "9007199254740992"; }, s => { s.snapshot.viewVersion = "9007199254740994"; },
    s => { s.observer = null; }, s => { s.reflector.lastBatchId = "unexpected"; },
    s => { s.observer.lastResult = {}; }, s => { s.snapshot.active = new Array(4097).fill(null); },
    s => { s.unexpected = "x".repeat(8 * 1024 * 1024); },
    s => { s.snapshot.active = [{ text: "must not hydrate" }]; },
    // Structurally valid stage progress must still bind its last store revision to the bundle cut.
    s => { s.observer = { stage: "observer", processingStart: s.checkpoint.start, revision: "1", cursor: { stage: "observer", capturedRevision: "9007199254740994" }, lastBatchId: "batch", lastBatchDigest: "a".repeat(64), lastResult: { stageRevision: "1", scopeRevision: "9007199254740996", cursor: { stage: "observer", capturedRevision: "9007199254740994" }, recordIds: [] } }; s.checkpoint.current = "9007199254740994"; s.snapshot.cut = "9007199254740995"; },
    s => { s.reflector = { stage: "reflector", processingStart: s.checkpoint.start, revision: "1", cursor: { stage: "reflector", after: { revision: "9007199254740994", ordinal: "0" } }, lastBatchId: "batch", lastBatchDigest: "a".repeat(64), lastResult: { stageRevision: "1", scopeRevision: "9007199254740995", cursor: { stage: "reflector", after: { revision: "9007199254740994", ordinal: "0" } }, recordIds: [] } }; },
  ];
  for (const key of Object.keys(scope)) {
    mutations.push(s => { s.scope[key] = "foreign"; }, s => { s.snapshot.scope[key] = "foreign"; });
  }
  for (const mutate of mutations) {
    const bad = structuredClone(good); mutate(bad);
    assert.deepEqual(await createRuntimeStore(() => wire(bad)).readProjectionState(scoped), invalid, String(mutate));
  }
});

test("projection consumer refuses an oversized complete metadata reply, not a successful prefix", async () => {
  const largeScope = Object.fromEntries(Object.keys(scope).map(key => [key, key === "nativeGeneration" ? null : "x".repeat(1024)])) as unknown as RuntimeScope;
  const bundle = state();
  const active = Array.from({ length: 1000 }, (_, i) => ({
    header: { scope: largeScope, id: `record-${i}`, kind: "observation", createdRevision: String(i + 2), appendOrdinal: "0", admittedClassification: { kind: "not_configured" }, payloadDigest: `om-record-payload-v1-sha256:${"a".repeat(64)}` },
    birthWindow: "0", bounds: { start: { segment: "1", item: "1", message: "0", fragment: "0" }, end: { segment: "1", item: "1", message: "0", fragment: "0" } }, origin: "observer",
  }));
  const result = { ...bundle, scope: largeScope, snapshot: { ...bundle.snapshot, scope: largeScope, active } };
  const reply = JSON.stringify({ wireVersion: 2, status: "ok", operation: "read_projection_state", scope: largeScope, result });
  assert.ok(Buffer.byteLength(JSON.stringify(result)) > 8 * 1024 * 1024);
  assert.ok(Buffer.byteLength(reply) < 12 * 1024 * 1024);
  assert.deepEqual(await createRuntimeStore(() => reply).readProjectionState({ ...scoped, scope: largeScope }), invalid);
});

test("projection request is copied before native await and rejects model-selected windows or malformed scope", async () => {
  let release!: (s: string) => void, captured = "";
  const store = createRuntimeStore(request => { captured = request; return new Promise<string>(resolve => { release = resolve; }); });
  const request = structuredClone(scoped), pending = store.readProjectionState(request);
  request.scope.sessionId = "mutated"; request.databasePath = "/changed";
  assert.deepEqual(JSON.parse(captured), { wireVersion: 2, databasePath: scoped.databasePath, command: { operation: "read_projection_state", scope } });
  release(wire(state())); assert.equal((await pending).status, "ok");
  let called = false;
  const refusing = createRuntimeStore(() => { called = true; throw Error(); });
  for (const request of [{ ...scoped, cut: "0" }, { ...scoped, processingStart: "0" }, { ...scoped, scope: { ...scope, extra: true } }]) {
    assert.deepEqual(await refusing.readProjectionState(request), { wireVersion: 2, status: "error", code: "INVALID_REQUEST" });
  }
  assert.equal(called, false);
});
