import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFile, readdir, rm, symlink, chmod, stat } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { createAcceptedCapture } from "./accepted-capture.ts";
import { ownTurn, descriptor, snapshotJson } from "./capture-data.ts";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { captureFixture, actualStore, addonPath, gate, target } from "./capture-test-fixture.ts";
import { readStorageIdentity } from "./storage-identity.ts";
import { capturePolicyBoundary } from "./standalone-policy.ts";
import type { RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";

async function stored(f: Awaited<ReturnType<typeof captureFixture>>) {
  const identity = await readStorageIdentity({ stateRoot: f.stateRoot, agentId: "main", nativeStoreId: f.nativeStore });
  assert.ok(identity);
  const locator = { hostNamespace: identity.hostNamespace, agentId: "main", nativeStoreId: f.nativeStore, sessionKey: "agent:main:main", sessionId: "old" };
  return { identity, locator, databasePath: identity.databasePath };
}
test("real capture owns bytes, persists before ACK, reopens and reconciles duplicate/conflict", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); const turn = f.turn(); const expected = JSON.stringify(turn.messages);
    const pending = c.commitTurn(turn);
    turn.messages[0].content = "changed after invocation"; turn.admission.entryId = "changed";
    assert.deepEqual(await pending, { status: "committed" });
    const { identity, locator, databasePath } = await stored(f);
    assert.equal((await stat(databasePath)).mode & 0o777, 0o600);
    const acquired = await actualStore().acquire({ databasePath, locator, nativeGeneration: "historical-generation" }); assert.equal(acquired.status, "ok");
    if (acquired.status !== "ok") assert.fail();
    const read = await actualStore().read({ databasePath, scope: acquired.scope, advancementId: "accepted" });
    assert.equal(read.status, "ok"); if (read.status !== "ok") assert.fail();
    assert.equal(read.result.target?.messagesJson, expected);
    assert.deepEqual(read.result.target?.target, descriptor(ownTurn(f.turn()), f.nativeStore));
    await c.dispose();
    const reopened = f.consumer(); assert.deepEqual(await reopened.commitTurn(f.turn()), { status: "duplicate" });
    const other = f.turn(); other.messages[0].content = "conflicting bytes";
    await assert.rejects(reopened.commitTurn(other), /OM_CAPTURE_REFUSED/);
    assert.equal((await stored(f)).identity.hostNamespace, identity.hostNamespace);
    await reopened.dispose();
  } finally { await f.clean(); }
});
test("capture scheduling follows verified save, never holds ACK, and refuses stale or uncertain results", async () => {
  for (const mode of ["saved", "wake-throws", "disabled", "uncertain"] as const) {
    const f = await captureFixture(), issued = gate(), release = gate();
    const store = actualStore(), wakes: unknown[] = [], diagnostics: string[] = [];
    let acknowledged = false;
    try {
      const c = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
        loadStore: async () => ({ ...store, async capture(request) {
          const saved = await store.capture(request); issued.release(); await release.promise;
          return mode === "uncertain" ? { wireVersion: 2, status: "error", code: "INVALID_REPLY" } : saved;
        } }), diagnostic: code => { diagnostics.push(code); },
        onCaptured(activation) {
          assert.equal(acknowledged, false); assert.ok(Object.isFrozen(activation)); wakes.push(activation);
          if (mode === "wake-throws") throw new Error("protected notification failure");
        } });
      const pending = c.commitTurn(f.turn());
      const rejected = mode === "disabled" || mode === "uncertain" ? assert.rejects(pending) : undefined;
      await Promise.race([issued.promise, pending]);
      assert.deepEqual(wakes, []);
      if (mode === "disabled") f.cfg.plugins.entries["observational-memory"].enabled = false;
      release.release();
      if (rejected) { await rejected; assert.deepEqual(wakes, []); }
      else {
        assert.deepEqual(await pending, { status: "committed" }); acknowledged = true;
        assert.deepEqual(wakes, [{ agentId: "main", sessionId: "old", sessionKey: "agent:main:main", storePath: f.nativeStore }]);
        assert.deepEqual(diagnostics, mode === "wake-throws" ? ["OM_WORK_WAKE_FAILED"] : []);
        acknowledged = false;
        assert.deepEqual(await c.commitTurn(f.turn()), { status: "duplicate" });
        assert.equal(wakes.length, 2, "redelivery can recover a lost scheduling notification");
      }
      await c.dispose();
    } finally { release.release(); await f.clean(); }
  }
});
test("best-effort reset does not create unused storage and failures produce only fixed diagnostics", async () => {
  const f = await captureFixture();
  const diagnostics: string[] = [];
  try {
    const store = actualStore();
    const c = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
      loadStore: async () => ({ ...store, async resetLocator() { throw new Error("protected failure contents"); } }),
      diagnostic: code => { diagnostics.push(code); } });
    const event = { reason: "reset", sessionKey: "agent:main:main", sessionId: "old" };
    const context = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    await c.sessionEnd(event, context);
    assert.deepEqual(await readdir(f.stateRoot), []); assert.deepEqual(diagnostics, []);
    await c.commitTurn(f.turn());
    await c.sessionEnd(event, context);
    assert.deepEqual(diagnostics, ["OM_RESET_FAILED"]);
    // Reset failure never ends or revokes the same native identity.
    assert.deepEqual(await c.commitTurn(f.turn("after-failure")), { status: "committed" });
    await c.sessionEnd(event, { ...context, sessionId: "contradictory" });
    assert.deepEqual(diagnostics, ["OM_RESET_FAILED", "OM_RESET_FAILED"]);
    await c.dispose();
  } finally { await f.clean(); }
});
test("held unsaved capture may enter the new window after reset without moving its checkpoint", async () => {
  const f = await captureFixture();
  try {
    const store = actualStore(), issued = gate(), release = gate();
    const first = f.consumer(); await first.commitTurn(f.turn()); await first.dispose();
    const c = f.consumer({ ...store, async capture(request) { issued.release(); await release.promise; return store.capture(request); } });
    const pending = c.commitTurn(f.turn("late")); await Promise.race([issued.promise, pending]);
    try {
      await c.sessionEnd({ reason: "new", sessionId: "old", sessionKey: "agent:main:main" }, { agentId: "main", sessionId: "old", sessionKey: "agent:main:main" });
    } finally { release.release(); }
    assert.deepEqual(await pending, { status: "committed" });
    const { databasePath, locator } = await stored(f);
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: "historical-generation" });
    assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const checkpoint = await store.readCheckpoint({ databasePath, scope: acquired.scope });
    assert.equal(checkpoint.status, "ok"); if (checkpoint.status !== "ok") assert.fail();
    assert.deepEqual(checkpoint.result, { start: "1", current: "1" });
    const late = await store.read({ databasePath, scope: acquired.scope, advancementId: "late" });
    assert.equal(late.status, "ok"); if (late.status !== "ok") assert.fail();
    assert.equal(late.result.target?.recordedRevision, "2");
    await c.dispose();
  } finally { await f.clean(); }
});
test("config, source, anchors, unsupported policy and placement deny before metadata effects", async () => {
  for (const kind of ["disabled", "changed-config", "mismatch", "worker", "alias", "counter", "parent", "unassociated", "required", "custom"] as const) {
    const f = await captureFixture();
    try {
      const turn = f.turn();
      if (kind === "disabled") f.cfg.plugins.entries["observational-memory"].config.enabled = false;
      if (kind === "changed-config") f.cfg.plugins.entries["observational-memory"].config.context = { recentTokens: 123 };
      if (kind === "mismatch") f.setSession("replacement");
      if (kind === "worker") turn.admission.agentId = turn.terminal.agentId = "om-worker";
      if (kind === "alias") turn.sessionKey = turn.admission.sessionKey = turn.terminal.sessionKey = "main";
      if (kind === "counter") turn.terminal.rawSeq = Number.MAX_SAFE_INTEGER + 1;
      if (kind === "parent") delete (turn.terminal as any).effectiveParentId;
      if (kind === "unassociated") f.setInventory([f.legacyStore]);
      const policy = kind === "required" || kind === "custom" ? { mode: kind } : undefined;
      const c = f.consumer(undefined, policy);
      await assert.rejects(c.commitTurn(turn));
      assert.deepEqual(await readdir(f.stateRoot), [], kind); await c.dispose();
    } finally { await f.clean(); }
  }
});
test("accepted capture still rejects bootstrap-only host metadata before lookup or storage", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer();
    const publicTarget = { agentId: "main", sessionId: "old", sessionKey: "agent:main:main", storePath: f.nativeStore };
    for (const key of ["expectedLifecycleRevision", "expectedWriterRunId"]) {
      const sessionTarget = { ...publicTarget, [key]: "opaque" };
      for (const extra of [{ sessionTarget }, { runtimeContext: { sessionTarget } }]) {
        const turn = { ...f.turn(), ...extra };
        assert.throws(() => ownTurn(turn));
        await assert.rejects(c.commitTurn(turn));
      }
    }
    assert.deepEqual(f.lookups, []); assert.deepEqual(await readdir(f.stateRoot), []);
    await c.dispose();
  } finally { await f.clean(); }
});
test("snapshot refuses getters, toJSON, holes, cycles, unsupported omission and bounded payloads without executing callbacks", async () => {
  let called = false;
  for (const value of [{ get x() { called = true; return 1; } }, { toJSON() { called = true; return {}; } },
    { x: undefined }, { x: Infinity }, { x: 1n }, [undefined], new Array(2), new Date(), new Proxy({}, { ownKeys() { called = true; return []; } })]) assert.throws(() => snapshotJson(value));
  assert.equal(called, false);
  const cycle: any = {}; cycle.x = cycle; assert.throws(() => snapshotJson(cycle));
  assert.throws(() => snapshotJson(["x".repeat(4 * 1024 * 1024)]));
  const f = await captureFixture();
  try {
    const c = f.consumer(); const t = f.turn(); (t as any).messages = Array(4097).fill({});
    await assert.rejects(c.commitTurn(t)); assert.deepEqual(await readdir(f.stateRoot), []); await c.dispose();
  } finally { await f.clean(); }
});
test("reset cleanup and session end neither wait for nor fence a held real capture",  async () => {
  const f = await captureFixture();
  try {
    const store = actualStore(), issued = gate(), release = gate();
    const c = f.consumer({ ...store, async capture(request) { const result = await store.capture(request); issued.release(); await release.promise; return result; } });
    const result = c.commitTurn(f.turn());
    await Promise.race([issued.promise, result]);
    try {
      await c.cleanup({ reason: "reset", sessionKey: "agent:main:main" });
      await c.cleanup({ reason: "new", sessionKey: "agent:main:main" });
      await c.sessionEnd({ reason: "reset", sessionKey: "agent:main:main", sessionId: "old" }, { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" });
      const { databasePath, locator } = await stored(f);
      const acquired = await store.acquire({ databasePath, locator, nativeGeneration: "historical-generation" });
      assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
      const checkpoint = await store.readCheckpoint({ databasePath, scope: acquired.scope });
      assert.equal(checkpoint.status, "ok"); if (checkpoint.status !== "ok") assert.fail();
      assert.deepEqual(checkpoint.result, { start: "1", current: "1" });
    } finally { release.release(); }
    assert.deepEqual(await result, { status: "committed" });
    assert.deepEqual(await c.commitTurn(f.turn()), { status: "duplicate" });
    assert.deepEqual(await c.commitTurn(f.turn("after-reset")), { status: "committed" });
    await c.dispose();
  } finally { await f.clean(); }
});
test("refused acquisition and unconfirmed writes withhold ACK; later delivery saves or reconciles", async () => {
  for (const kind of ["refused-acquire", "unconfirmed-write"] as const) {
    const f = await captureFixture();
    try {
      const store = actualStore(); let attempts = 0;
      const c = f.consumer({ ...store,
        async acquire(request) {
          attempts++;
          return kind === "refused-acquire" ? { wireVersion: 2, status: "error", code: "STORAGE_FAILURE" } : store.acquire(request);
        },
        async capture(request) { await store.capture(request); return { wireVersion: 2, status: "error", code: "INVALID_REPLY" }; },
      });
      await assert.rejects(c.commitTurn(f.turn())); assert.equal(attempts, 1, "no internal retry"); await c.dispose();
      const resumed = f.consumer();
      assert.deepEqual(await resumed.commitTurn(f.turn()), { status: kind === "refused-acquire" ? "committed" : "duplicate" });
      await resumed.dispose();
    } finally { await f.clean(); }
  }
});
test("reserved writer refuses capture without ACK and identical redelivery commits after release", { timeout: 15_000 }, async t => {
  const f = await captureFixture(), store = actualStore();
  let child: ReturnType<typeof spawn> | undefined;
  let closed: Promise<{ code: number | null; signal: NodeJS.Signals | null }> | undefined;
  let lines: ReturnType<typeof createInterface> | undefined;
  let consumer: ReturnType<typeof createAcceptedCapture> | undefined;
  try {
    const seedConsumer = f.consumer();
    try { assert.deepEqual(await seedConsumer.commitTurn(f.turn("seed")), { status: "committed" }); }
    finally { await seedConsumer.dispose(); }
    const { databasePath, locator } = await stored(f);
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: "historical-generation" });
    assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const scoped = { databasePath, scope: acquired.scope };
    const turn = f.turn("contended"), owned = ownTurn(turn);
    const replies: Awaited<ReturnType<RuntimeStore["acquire"]>>[] = [];
    const captureReplies: Awaited<ReturnType<RuntimeStore["capture"]>>[] = [];
    let acquireCalls = 0, captureCalls = 0, acknowledgments = 0, wakes = 0;
    consumer = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
      loadStore: async () => ({ ...store,
        async acquire(request) { acquireCalls++; const reply = await store.acquire(request); replies.push(reply); return reply; },
        async capture(request) { captureCalls++; const reply = await store.capture(request); captureReplies.push(reply); return reply; },
      }), onCaptured() { wakes++; } });
    const fixturePath = fileURLToPath(new URL("../../../../target/debug/examples/native_admission_fixture", import.meta.url));
    child = spawn(fixturePath, ["reserved", databasePath], { stdio: ["pipe", "pipe", "pipe"], signal: t.signal });
    closed = new Promise(resolve => { child!.once("close", (code, signal) => resolve({ code, signal })); });
    lines = createInterface({ input: child.stdout! });
    await Promise.race([
      new Promise<void>((resolve, reject) => {
        child!.once("error", reject);
        lines!.on("line", line => { if (line === "LOCKED") resolve(); });
      }),
      closed.then(() => { throw new Error("reserved fixture closed before LOCKED"); }),
    ]);
    await assert.rejects(consumer.commitTurn(turn).then(reply => { acknowledgments++; return reply; }), /^Error: OM_CAPTURE_REFUSED$/);
    assert.equal(acquireCalls, 1, "one real acquisition, no internal retry");
    // Existing-scope acquisition is read-only and can succeed under a reserved
    // writer. The first actual capture must still refuse without ACK or wake.
    assert.equal(replies.length, 1); assert.equal(replies[0].status, "ok");
    assert.deepEqual(captureReplies, [{ wireVersion: 2, status: "error", code: "STORAGE_FAILURE" }]);
    assert.equal(captureCalls, 1); assert.equal(acknowledgments, 0); assert.equal(wakes, 0);
    assert.equal(child.exitCode, null); assert.equal(child.signalCode, null);
    const absent = await store.read({ ...scoped, advancementId: turn.advancementKey });
    assert.equal(absent.status, "ok"); if (absent.status !== "ok") assert.fail();
    assert.equal(absent.result.target, null, "target is absent while writer remains reserved");
    assert.equal(child.exitCode, null); assert.equal(child.signalCode, null);
    child.stdin!.end("release\n");
    assert.deepEqual(await closed, { code: 0, signal: null });
    assert.deepEqual(await consumer.commitTurn(turn).then(reply => { acknowledgments++; return reply; }), { status: "committed" });
    assert.equal(acquireCalls, 2); assert.equal(replies[1].status, "ok");
    assert.equal(captureCalls, 2); assert.equal(acknowledgments, 1); assert.equal(wakes, 1);
    for (const expected of [ownTurn(f.turn("seed")), owned]) {
      const saved = await store.read({ ...scoped, advancementId: expected.advancementKey });
      assert.equal(saved.status, "ok"); if (saved.status !== "ok") assert.fail();
      assert.equal(saved.result.target?.messagesJson, expected.messagesJson);
      assert.deepEqual(saved.result.target?.target, descriptor(expected, f.nativeStore));
    }
  } finally {
    // Release on any assertion failure and join before removing its database.
    if (child?.stdin && !child.stdin.writableEnded && !child.stdin.destroyed) child.stdin.end("release\n");
    try { await closed; }
    finally { lines?.close(); await consumer?.dispose(); await f.clean(); }
  }
});
test("obstruction starts at first actual capture after acquisition, withholding ACK/wake until identical redelivery", { timeout: 15_000 }, async t => {
  const f = await captureFixture(), diagnostics: unknown[] = [];
  const store = loadNativeBinding(addonPath, event => diagnostics.push(event)).runtimeStore;
  let child: ReturnType<typeof spawn> | undefined;
  let closed: Promise<{ code: number | null; signal: NodeJS.Signals | null }> | undefined;
  let lines: ReturnType<typeof createInterface> | undefined;
  let consumer: ReturnType<typeof createAcceptedCapture> | undefined;
  try {
    const seedConsumer = f.consumer();
    try { assert.deepEqual(await seedConsumer.commitTurn(f.turn("seed")), { status: "committed" }); }
    finally { await seedConsumer.dispose(); }
    const { databasePath, locator } = await stored(f);
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: "historical-generation" });
    assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const scoped = { databasePath, scope: acquired.scope };
    const turn = f.turn("contended"), owned = ownTurn(turn);
    const requests: Parameters<RuntimeStore["capture"]>[0][] = [];
    const replies: Awaited<ReturnType<RuntimeStore["capture"]>>[] = [];
    let acquireCalls = 0, captureCalls = 0, acknowledgments = 0, wakes = 0;
    consumer = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
      loadStore: async () => ({ ...store,
        async acquire(request) {
          acquireCalls++; const reply = await store.acquire(request);
          assert.equal(reply.status, "ok", "real acquisition must complete before obstruction");
          if (acquireCalls === 1) assert.equal(child, undefined, "no obstruction during acquisition");
          return reply;
        },
        async capture(request) {
          captureCalls++; requests.push(structuredClone(request));
          if (captureCalls === 1) {
            assert.equal(acquireCalls, 1);
            const fixturePath = fileURLToPath(new URL("../../../../target/debug/examples/native_admission_fixture", import.meta.url));
            child = spawn(fixturePath, ["reserved", databasePath], { stdio: ["pipe", "pipe", "pipe"], signal: t.signal });
            closed = new Promise(resolve => { child!.once("close", (code, signal) => resolve({ code, signal })); });
            lines = createInterface({ input: child.stdout! });
            await Promise.race([
              new Promise<void>((resolve, reject) => { child!.once("error", reject); lines!.on("line", line => { if (line === "LOCKED") resolve(); }); }),
              closed.then(() => { throw new Error("reserved fixture closed before LOCKED"); }),
            ]);
          }
          const reply = await store.capture(request); replies.push(reply); return reply;
        },
      }), onCaptured() { wakes++; } });
    await assert.rejects(consumer.commitTurn(turn).then(reply => { acknowledgments++; return reply; }), /^Error: OM_CAPTURE_REFUSED$/);
    assert.equal(acquireCalls, 1); assert.equal(captureCalls, 1, "no internal retry");
    assert.deepEqual(replies, [{ wireVersion: 2, status: "error", code: "STORAGE_FAILURE" }]);
    assert.equal(acknowledgments, 0); assert.equal(wakes, 0);
    assert.deepEqual(diagnostics, [
      { version: 1, layer: "native", operation: "capture", site: "capture_store_acquisition", sqliteCode: 5 },
      { version: 1, layer: "typescript", operation: "capture", site: "reply_refused", code: "STORAGE_FAILURE" },
    ]);
    const absent = await store.read({ ...scoped, advancementId: turn.advancementKey });
    assert.equal(absent.status, "ok"); if (absent.status !== "ok") assert.fail();
    assert.equal(absent.result.target, null);
    assert.ok(child); assert.equal(child.exitCode, null); assert.equal(child.signalCode, null);
    child.stdin!.end("release\n"); assert.deepEqual(await closed, { code: 0, signal: null });
    assert.deepEqual(await consumer.commitTurn(turn).then(reply => { acknowledgments++; return reply; }), { status: "committed" });
    assert.equal(acquireCalls, 2); assert.equal(captureCalls, 2); assert.equal(acknowledgments, 1); assert.equal(wakes, 1);
    assert.deepEqual(requests[1], requests[0], "one identical explicit redelivery");
    assert.equal(diagnostics.length, 2);
    for (const expected of [ownTurn(f.turn("seed")), owned]) {
      const saved = await store.read({ ...scoped, advancementId: expected.advancementKey });
      assert.equal(saved.status, "ok"); if (saved.status !== "ok") assert.fail();
      assert.equal(saved.result.target?.messagesJson, expected.messagesJson);
      assert.deepEqual(saved.result.target?.target, descriptor(expected, f.nativeStore));
    }
  } finally {
    if (child?.stdin && !child.stdin.writableEnded && !child.stdin.destroyed) child.stdin.end("release\n");
    try { await closed; } finally { lines?.close(); await consumer?.dispose(); await f.clean(); }
  }
});
test("reset retains exact old identity while replacement capture remains available",  async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn());
    await c.cleanup({ reason: "reset", sessionKey: "agent:main:main" });
    f.setSession("replacement"); await c.commitTurn(f.turn("replacement-accepted", "replacement"));
    const before = f.lookups.length;
    await c.sessionEnd({ reason: "reset", sessionKey: "agent:main:main", sessionId: "old" }, { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" });
    assert.equal(f.lookups.length, before, "deletion must never look up current incarnation");
    const { locator, databasePath } = await stored(f);
    assert.equal((await actualStore().acquire({ databasePath, locator, nativeGeneration: "historical-generation" })).status, "ok");
    assert.deepEqual(await c.commitTurn(f.turn("replacement-accepted", "replacement")), { status: "duplicate" });
    for (const reason of ["compaction", "shutdown", "restart", "unknown"]) await c.sessionEnd({ reason }, {});
    await c.dispose();
  } finally { await f.clean(); }
});
test("exact deletion duplicates share terminal failure without replaying retirement", async () => {
  const f = await captureFixture(); let calls = 0;
  const consumer = createAcceptedCapture({ host: f.host, config: f.config, environment: target,
    loadSdk: async () => f.sdk, loadStore: async () => actualStore(),
    async retireAfterClose() { calls++; throw new Error("protected cleanup detail"); } });
  try {
    await consumer.commitTurn(f.turn());
    const event = { reason: "deleted", sessionId: "old", sessionKey: "agent:main:main" };
    const context = { agentId: "main", sessionId: event.sessionId, sessionKey: event.sessionKey };
    const ended = consumer.sessionEnd(event, context);
    assert.equal(consumer.sessionEnd(event, context), ended);
    await assert.rejects(ended, /^Error: OM_CAPTURE_REFUSED$/);
    assert.equal(consumer.sessionEnd(event, context), ended);
    await assert.rejects(consumer.commitTurn(f.turn("after-delete")));
    assert.equal(calls, 1);
  } finally { await consumer.dispose(); await f.clean(); }
});
test("ended event settles pending real acquisition and retires its exact locator", async () => {
  const f = await captureFixture();
  try {
    const store = actualStore(), issued = gate(), release = gate();
    const c = f.consumer({ ...store, async acquire(request) { issued.release(); await release.promise; return store.acquire(request); } });
    const pending = c.commitTurn(f.turn()), rejected = assert.rejects(pending);
    await Promise.race([issued.promise, pending]);
    const ended = c.sessionEnd({ reason: "deleted", sessionId: "old", sessionKey: "agent:main:main" }, { agentId: "main", sessionId: "old", sessionKey: "agent:main:main" });
    let settled = false; void ended.then(() => { settled = true; }); await Promise.resolve(); assert.equal(settled, false);
    release.release(); await rejected; await ended;
    const { databasePath, locator } = await stored(f);
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: null });
    assert.equal(acquired.status, "error"); if (acquired.status !== "error") assert.fail(); assert.equal(acquired.code, "RETIRED_SCOPE");
    await c.dispose();
  } finally { await f.clean(); }
});
test("ended event settles metadata-only initializer and tombstones the absent native target", async () => {
  const f = await captureFixture();
  try {
    const store = actualStore(), entered = gate(), release = gate();
    const c = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
      async loadStore() { entered.release(); await release.promise; return store; } });
    const pending = c.commitTurn(f.turn()), rejected = assert.rejects(pending);
    await Promise.race([entered.promise, pending]);
    const { databasePath, locator } = await stored(f);
    await assert.rejects(stat(databasePath), { code: "ENOENT" });
    const ended = c.sessionEnd({ reason: "deleted", sessionId: "old", sessionKey: "agent:main:main" }, { agentId: "main", sessionId: "old", sessionKey: "agent:main:main" });
    let settled = false; void ended.then(() => { settled = true; }); await Promise.resolve(); assert.equal(settled, false);
    release.release(); await rejected; await ended;
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: null });
    assert.equal(acquired.status, "error"); if (acquired.status !== "error") assert.fail(); assert.equal(acquired.code, "RETIRED_SCOPE");
    await c.dispose();
  } finally { await f.clean(); }
});
test("missing binding, changed inventory, contradictory ended event and absent metadata hold deletion",  async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn());
    const event = { reason: "deleted", sessionId: "old", sessionKey: "agent:main:main" }, context = { agentId: "main", sessionId: "old", sessionKey: "agent:main:main" };
    await assert.rejects(c.sessionEnd(event, { ...context, sessionId: "replacement" }));
    f.setInventory([f.legacyStore]); await assert.rejects(c.sessionEnd(event, context));
    f.setInventory([f.nativeStore]);
    await rm(join(f.stateRoot, "observational-memory", "main", "source-store-binding.json"));
    await assert.rejects(c.sessionEnd(event, context)); await c.dispose();
    const empty = await captureFixture();
    try { await assert.rejects(empty.consumer().sessionEnd(event, context)); assert.deepEqual(await readdir(empty.stateRoot), []); } finally { await empty.clean(); }
  } finally { await f.clean(); }
});
test("disable and restart fence access without persisted retirement; historical generation survives restart", async () => {
  const f = await captureFixture();
  try {
    for (const reason of ["disable", "restart"]) {
      const c = f.consumer(); const result = await c.commitTurn(f.turn()); assert.ok(["committed", "duplicate"].includes(result.status));
      await c.cleanup({ reason }); await assert.rejects(c.commitTurn(f.turn())); await c.dispose();
    }
    assert.deepEqual(await f.consumer().commitTurn(f.turn()), { status: "duplicate" });
  } finally { await f.clean(); }
});
test("source symlink alias uses physical inventory identity; plugin-owned symlinks and weak permissions refuse", async () => {
  const f = await captureFixture();
  try {
    const alias = join(f.root, "source-alias.sqlite"); await symlink(f.nativeStore, alias);
    const t = f.turn(); t.admission.storePath = t.terminal.storePath = alias;
    const c = f.consumer(); assert.deepEqual(await c.commitTurn(t), { status: "committed" }); await c.dispose();
    const binding = join(f.stateRoot, "observational-memory", "main", "source-store-binding.json");
    await chmod(binding, 0o644); await assert.rejects(f.consumer().commitTurn(f.turn())); await chmod(binding, 0o600);
    const saved = await readFile(binding); await rm(binding); const outside = join(f.root, "binding.json");
    const { writeFile } = await import("node:fs/promises"); await writeFile(outside, saved, { mode: 0o600 }); await symlink(outside, binding);
    await assert.rejects(f.consumer().commitTurn(f.turn()));
  } finally { await f.clean(); }
});
test("concrete boundary permits exact capture commit only, never model/search/exposure/derived content", async () => {
  const f = await captureFixture();
  try {
    const c = f.consumer(); await c.commitTurn(f.turn()); const { identity, databasePath, locator } = await stored(f);
    const result = await actualStore().acquire({ databasePath, locator, nativeGeneration: "historical-generation" }); assert.equal(result.status, "ok"); if (result.status !== "ok") assert.fail();
    const p = capturePolicyBoundary({ scope: result.scope, identity, advancementId: "accepted", digest: "d", policyRevision: "p", assertCurrent: async () => {}, assertLive() {}, subscribe() { return () => {}; } });
    for (const action of ["model_request", "record_access", "source_access", "search_rank"] as const) assert.notEqual((await p.boundary.guard({ action, manifest: p.manifest }, () => assert.fail())).status, "allowed");
    const { prepareEmbedding } = await import("./embeddings.ts");
    const embedding = prepareEmbedding({ protocol: "openai-compatible", provider: "synthetic", baseUrl: "http://127.0.0.1/v1", model: "fixture", profileVersion: "space-1", dimensions: 2, auth: "host-api-key" },
      [{ ...p.manifest[0], kind: "observation" }], ["verified text"], "documents");
    assert.notEqual((await p.boundary.guard(embedding.request, () => assert.fail())).status, "allowed");
    assert.notEqual((await p.boundary.guard({ action: "commit", manifest: [{ ...p.manifest[0], contentDigest: "other" }] }, () => assert.fail())).status, "allowed");
    assert.notEqual((await p.boundary.expose({ use: "recall", manifest: p.manifest, proposed: { kind: "not_configured" }, contentDigest: "d" }, () => assert.fail())).status, "allowed");
    p.boundary.dispose(); await c.dispose();
  } finally { await f.clean(); }
});
