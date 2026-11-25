import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { descriptor, ownTurn } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, prepareInitialHistorySnapshot } from "./history-correspondence.ts";
import { acquireInitialHistorySnapshot } from "./history-intake.ts";
import type { HistoryIntakeRequest, HistoryIntakeSdk, NativeHistoryContainerBinding, NativeHistoryContainerCapability, NativeHistoryRead } from "./history-intake.ts";

const unavailable = /^Error: OM_HISTORY_INTAKE_UNAVAILABLE$/;
function deferred<T>() {
  let resolve!: (value: T) => void, reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
function fixture() {
  const scope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "source", nativeStoreId: "/physical/source.sqlite",
    sessionKey: "opaque-host-verified-key", sessionId: "session", lineageId: "lineage", nativeGeneration: "accepted-generation", pluginScopeEpoch: "epoch" };
  const messages = [{ role: "user", content: [{ type: "text", text: "activation" }], timestamp: 123,
    __openclaw: { senderIsOwner: false, transport: { channel: "synthetic", messageId: "origin" } } }, { role: "assistant", content: "reply" }];
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration,
    storePath: "/configured/logical.sqlite", entryId: "admission", rawSeq: 900, effectiveParentId: "effective-not-raw", activeMessagePosition: 800 };
  const turn = ownTurn({ advancementKey: "delivery", admission: { ...anchor, logicalTurnId: "turn", role: "user" },
    terminal: { ...anchor, entryId: "terminal", rawSeq: 950, activeMessagePosition: 850 },
    sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages });
  const request: HistoryIntakeRequest = { locator: { agentId: scope.agentId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, storePath: anchor.storePath },
    physicalStore: { stateRoot: "/physical/state-root", agentId: scope.agentId, nativeStoreId: scope.nativeStoreId },
    captureScope: scope, historicalScope: { ...scope, nativeGeneration: null },
    capture: { recordedRevision: "2", target: descriptor(turn, scope.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: turn.messagesJson },
    windowId: "owner-window", configurationRevision: "a".repeat(64), hostProfile: "openclaw-2026.11.5",
    sourceFormat: "openclaw-2026.11.5/retained-events-v1", importId: "initial-history", limits: { ...HISTORY_INTAKE_LIMITS } };
  const events = [
    { type: "session", version: 4, id: "session", cwd: "/synthetic" },
    { type: "message", id: "old", parentId: null, timestamp: 1, message: { role: "user", content: "earlier café 漢字" } },
    { type: "message", id: "admission", parentId: "old", message: structuredClone(messages[0]) },
    { type: "message", id: "terminal", parentId: "admission", message: structuredClone(messages[1]) },
    { type: "message", id: "suffix", parentId: "terminal", message: { role: "user", content: "later suffix" } },
  ];
  const { capture, ...rest } = structuredClone(request);
  const current: NativeHistoryContainerBinding = { ...rest, operation: "native_history_container_read",
    boundary: { recordedRevision: capture.recordedRevision, target: capture.target, captureFormat: capture.captureFormat } };
  const authority = new AsyncLocalStorage<NativeHistoryContainerBinding>();
  const state: { closed: boolean; denied: boolean; reads: number; loads: string[]; args: NativeHistoryRead[];
    current: NativeHistoryContainerBinding; result: () => Promise<unknown>; afterRead: () => void | Promise<void> } = {
      closed: false, denied: false, reads: 0, loads: [], args: [], current, result: async () => events, afterRead() {},
    };
  const capability: NativeHistoryContainerCapability = {
    assertLive() { assert.equal(this, capability); if (state.closed) throw Error("private closure detail"); },
    async checkCurrent(binding) {
      assert.equal(this, capability); this.assertLive();
      if (state.denied) throw Error("private policy denial");
      assert.deepEqual(binding, state.current); // Fake persisted-boundary/config/physical-store authority.
    },
    async guard(binding, read) {
      assert.equal(this, capability); await this.checkCurrent(binding);
      return authority.run(binding, async () => {
        const result = await read(); await state.afterRead(); await this.checkCurrent(binding); return result;
      });
    },
  };
  const sdk = {
    receiver: "module receiver",
    async loadTranscriptEvents(args: NativeHistoryRead): Promise<unknown> {
      assert.equal(this, sdk); assert.equal(this.receiver, "module receiver");
      assert.ok(authority.getStore()); assert.deepEqual(authority.getStore(), state.current);
      assert.deepEqual(args, state.current.locator); assert.ok(Object.isFrozen(args));
      state.reads++; state.args.push(args); return state.result();
    },
  };
  async function load(specifier: "openclaw/plugin-sdk/session-store-runtime"): Promise<HistoryIntakeSdk> {
    state.loads.push(specifier); return sdk;
  }
  return { request, events, messages, state, sdk, capability, authority, load };
}

test("one bound public read retains its module receiver and exact configured arguments, returning only the valid prefix", async () => {
  const f = fixture();
  const expected = prepareInitialHistorySnapshot({ events: f.events, captureScope: f.request.captureScope,
    historicalScope: f.request.historicalScope, target: f.request.capture.target, firstDeliveredMessage: f.messages[0],
    importId: f.request.importId, limits: f.request.limits });
  const result = await acquireInitialHistorySnapshot(f.request, f.capability, f.load);
  assert.deepEqual(result, expected);
  assert.deepEqual(f.state.loads, ["openclaw/plugin-sdk/session-store-runtime"]);
  assert.equal(f.state.reads, 1);
  assert.deepEqual(Object.keys(f.state.args[0]).sort(), ["agentId", "sessionId", "sessionKey", "storePath"]);
  assert.notEqual(f.state.args[0].storePath, result.descriptor.scope.nativeStoreId);
  assert.equal(result.descriptor.scope.nativeGeneration, null);
  assert.equal(result.chunks.flatMap(c => c.entries).length, 2);
  assert.ok(!JSON.stringify(result).includes("later suffix"));
  assert.ok(Object.isFrozen(result));
});

test("snapshot refusal keeps only bounded content-free cause, not arbitrary host failures", async () => {
  const f = fixture();
  f.state.result = async () => [...f.events, { type: "unknown-SECRET", id: "unknown", parentId: "suffix", data: "SECRET" }];
  await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, f.load), (error: unknown) => {
    assert.ok(error instanceof Error); assert.equal(error.message, "OM_HISTORY_INTAKE_UNAVAILABLE");
    assert.deepEqual(error.cause, { stage: "snapshot_preparation", code: "UNSUPPORTED_SOURCE" });
    assert.equal(JSON.stringify(error.cause).includes("SECRET"), false); return true;
  });
  const host = fixture(); host.state.result = async () => { throw new Error("SECRET host path", { cause: "SECRET" }); };
  await assert.rejects(acquireInitialHistorySnapshot(host.request, host.capability, host.load), (error: unknown) => {
    assert.ok(error instanceof Error); assert.equal(error.message, "OM_HISTORY_INTAKE_UNAVAILABLE"); assert.equal(error.cause, undefined); return true;
  });
});
test("missing container capability or a denied exact binding cannot load or read history", async () => {
  for (const mode of ["absent", "boolean", "body-grant", "denied", "no-boundary"] as const) {
    const f = fixture();
    if (mode === "denied") f.state.denied = true;
    if (mode === "no-boundary") (f.state.current as any).boundary = null;
    const cap = mode === "absent" ? undefined : mode === "boolean" ? true : mode === "body-grant" ? { guard: f.capability.guard } : f.capability;
    await assert.rejects(acquireInitialHistorySnapshot(f.request, cap as NativeHistoryContainerCapability, f.load), unavailable);
    assert.equal(f.state.reads, 0, mode); assert.deepEqual(f.state.loads, [], mode);
  }
});

test("invalid complete saved captures and foreign bindings refuse before any SDK load or read", async () => {
  for (const change of [
    (r: any) => { r.capture.target.deliveredMessagesDigest.value = "0".repeat(64); },
    (r: any) => { r.capture.messagesJson = r.capture.messagesJson.replace("reply", "different second message"); },
    (r: any) => { r.capture.captureFormat = "projection"; },
    (r: any) => { r.capture.recordedRevision = "0"; },
    (r: any) => { r.capture.target.owner.engineId = "foreign"; },
    (r: any) => { r.capture.target.owner.pluginId = null; },
    (r: any) => { r.capture.target.admission.anchor.nativeGeneration = "foreign"; },
    (r: any) => { r.capture.target.terminal.nativeStoreId = "/foreign"; },
    (r: any) => { r.historicalScope.lineageId = "foreign"; },
    (r: any) => { r.physicalStore.nativeStoreId = "/foreign"; },
    (r: any) => { r.locator.sessionId = "foreign"; },
    (r: any) => { r.locator.storePath = "/unauthorized-logical-path"; },
    (r: any) => { r.hostProfile = "unsupported"; },
    (r: any) => { r.sourceFormat = "unsupported"; },
    (r: any) => { r.limits.maxEvents++; },
    (r: any) => { r.importId = ""; },
    (r: any) => { r.firstDeliveredMessage = { role: "user", content: "substitution" }; },
    (r: any) => {
      r.capture.messagesJson = '[{"role":"user","content":"activation"},{"role":"assistant","content":[9007199254740992]}]';
      r.capture.target.deliveredMessagesDigest.value = createHash("sha256").update("om-delivered-messages-json-v1\0").update(r.capture.messagesJson).digest("hex");
    },
  ]) {
    const f = fixture(); change(f.request);
    await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, f.load), unavailable);
    assert.equal(f.state.reads, 0); assert.deepEqual(f.state.loads, []);
  }
});

test("saved body, target, scopes, profile, limits and paths are owned before the first await", async () => {
  const f = fixture(), loading = deferred<void>(), loaded = deferred<HistoryIntakeSdk>();
  const pending = acquireInitialHistorySnapshot(f.request, f.capability, async specifier => {
    assert.equal(specifier, "openclaw/plugin-sdk/session-store-runtime"); loading.resolve(); return loaded.promise;
  });
  // The function's first await is the capability check, before the loader starts.
  const r = f.request as any;
  r.capture.messagesJson = "[]"; r.capture.target.admission.anchor.entryId = "substitution";
  r.capture.target.deliveredMessagesDigest.value = "0".repeat(64);
  r.locator.storePath = "/substitution"; r.physicalStore.nativeStoreId = "/substitution";
  r.captureScope.nativeGeneration = "substitution"; r.historicalScope.nativeGeneration = "substitution";
  r.importId = "substitution"; r.sourceFormat = "substitution"; r.hostProfile = "substitution";
  r.configurationRevision = "0".repeat(64); r.windowId = "substitution"; r.limits.maxEvents = 1;
  await loading.promise; loaded.resolve(f.sdk);
  const result = await pending;
  assert.equal(f.state.reads, 1); assert.equal(result.extent.boundaryEntryId, "admission");
  assert.equal(result.descriptor.importId, "initial-history"); assert.equal(result.descriptor.scope.nativeGeneration, null);
  assert.equal(f.state.args[0].storePath, "/configured/logical.sqlite");
});

test("reader results are captured before an asynchronous post-read check can mutate their bodies", async () => {
  const f = fixture();
  f.state.afterRead = async () => {
    (f.events[1].message as any).content = "changed after delivery";
    f.events[4].parentId = "invalid after delivery";
    await Promise.resolve();
  };
  const result = await acquireInitialHistorySnapshot(f.request, f.capability, f.load);
  assert.equal(JSON.parse(result.chunks[0].entries[1].rawJson).message.content, "earlier café 漢字");
});

test("closure after issue waits for actual delayed host settlement and withholds prepared data", async () => {
  const f = fixture(), started = deferred<void>(), native = deferred<unknown>();
  f.state.result = () => { started.resolve(); return native.promise; };
  const pending = acquireInitialHistorySnapshot(f.request, f.capability, f.load);
  let settled = false; void pending.then(() => { settled = true; }, () => { settled = true; });
  await started.promise; f.state.closed = true;
  await Promise.resolve(); assert.equal(settled, false);
  native.resolve(f.events);
  await assert.rejects(pending, unavailable); assert.equal(f.state.reads, 1);
});

test("even early guard revocation drains the issued uncancellable read before rejecting", async () => {
  const f = fixture(), started = deferred<void>(), native = deferred<unknown>(), revoke = deferred<void>(), guardExited = deferred<void>();
  f.state.result = () => { started.resolve(); return native.promise; };
  f.capability.guard = async (binding, read) => {
    const running = f.authority.run(binding, read); void running.catch(() => {});
    await revoke.promise; guardExited.resolve(); throw Error("private revocation");
  };
  const pending = acquireInitialHistorySnapshot(f.request, f.capability, f.load);
  let settled = false; void pending.then(() => { settled = true; }, () => { settled = true; });
  await started.promise; f.state.closed = true; revoke.resolve(); await guardExited.promise;
  await Promise.resolve(); assert.equal(settled, false);
  native.resolve(f.events); await assert.rejects(pending, unavailable); assert.equal(f.state.reads, 1);
});

test("closure or denial while the lazy SDK loads prevents issuing the native read", async () => {
  for (const mode of ["closed", "denied"] as const) {
    const f = fixture();
    await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, async () => {
      f.state[mode] = true; return f.sdk;
    }), unavailable);
    assert.equal(f.state.reads, 0);
  }
});

test("issue-point liveness refuses a read when the callback closes after guard authorization", async () => {
  const f = fixture();
  f.capability.guard = async (binding, read) => {
    await f.capability.checkCurrent(binding); f.state.closed = true;
    return f.authority.run(binding, read);
  };
  await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, f.load), unavailable);
  assert.equal(f.state.reads, 0);
});

test("fresh post-read checks reject changed exact session/store/window/config/boundary or policy", async () => {
  for (const change of [
    (f: ReturnType<typeof fixture>) => { (f.state.current as any).windowId = "next"; },
    (f: ReturnType<typeof fixture>) => { (f.state.current as any).configurationRevision = "b".repeat(64); },
    (f: ReturnType<typeof fixture>) => { (f.state.current.locator as any).sessionId = "replacement"; },
    (f: ReturnType<typeof fixture>) => { (f.state.current.physicalStore as any).nativeStoreId = "/replacement"; },
    (f: ReturnType<typeof fixture>) => { (f.state.current.captureScope as any).lineageId = "replacement"; },
    (f: ReturnType<typeof fixture>) => { (f.state.current.historicalScope as any).nativeGeneration = "replacement"; },
    (f: ReturnType<typeof fixture>) => { f.state.current.boundary.target.deliveredMessagesDigest.value = "b".repeat(64); },
    (f: ReturnType<typeof fixture>) => { f.state.denied = true; },
  ]) {
    const f = fixture();
    // Deliberately omit the fake guard's own post-check to exercise the consumer's
    // independent check after guard completion and before returning protected data.
    f.capability.guard = async (binding, read) => {
      await f.capability.checkCurrent(binding);
      return f.authority.run(binding, async () => { const result = await read(); change(f); return result; });
    };
    await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, f.load), unavailable);
    assert.equal(f.state.reads, 1);
  }
});

test("bad suffixes, refused limits, unsupported SDKs and native exceptions stay bounded with no retry", async () => {
  for (const mode of ["suffix", "limit", "native-error", "missing-export"] as const) {
    const f = fixture();
    if (mode === "suffix") f.events[4].parentId = "old";
    if (mode === "limit") {
      (f.request.limits as any).maxEvents = 4; (f.state.current.limits as any).maxEvents = 4;
    }
    if (mode === "native-error") f.state.result = async () => { throw Error("private source and host exception"); };
    await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability,
      mode === "missing-export" ? async () => ({} as HistoryIntakeSdk) : f.load), unavailable);
    assert.equal(f.state.reads, mode === "missing-export" ? 0 : 1);
  }
});

test("a guard cannot authorize by returning data without a read or issue a second read", async () => {
  for (const mode of ["no-read", "twice"] as const) {
    const f = fixture();
    f.capability.guard = async (binding, read) => f.authority.run(binding, async () => {
      if (mode === "no-read") return undefined as any;
      const first = await read();
      try { await read(); } catch { /* Even if a guard swallows it, release must refuse. */ }
      return first;
    });
    await assert.rejects(acquireInitialHistorySnapshot(f.request, f.capability, f.load), unavailable);
    assert.equal(f.state.reads, mode === "no-read" ? 0 : 1);
  }
});
