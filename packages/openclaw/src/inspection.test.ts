import assert from "node:assert/strict";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { registerCapturePlugin } from "./index.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
function authority(value = activation) {
  return { target: { ...value }, sandboxRequired: false, live: true, checks: 0,
    assertCurrent() { assert.equal(this.sandboxRequired, false); this.checks++; if (!this.live) throw Error("private authority details"); },
    retain() { throw Error("must not retain"); }, retainSession() { throw Error("must not drop actor"); } };
}
function invoke(f: Awaited<ReturnType<typeof captureFixture>>, method = "inspect", overrides: Record<string, unknown> = {}) {
  const replies: { ok: boolean; payload?: any; error?: any }[] = [];
  const promise = f.registrations.gateway[`observational-memory.${method}`].handler({ params: { sessionKey: activation.sessionKey },
    client: { connect: { scopes: ["operator.admin", "operator.write"] } }, sessionAccessAuthority: authority(), respond(ok: boolean, payload: unknown, error: unknown) { replies.push({ ok, payload, error }); }, ...overrides });
  return { replies, promise };
}
function registered(f: Awaited<ReturnType<typeof captureFixture>>, runtimeStore = loadNativeBinding(addonPath).runtimeStore) {
  const binding = loadNativeBinding(addonPath);
  registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding: () => ({ ...binding, runtimeStore }) });
}

test("registered inspection RPCs require explicit admin/profile/session admission, status is inert and archives are never created", async () => {
  const f = await captureFixture(); let calls = 0;
  try {
    const binding = loadNativeBinding(addonPath);
    registered(f, { ...binding.runtimeStore, async discoverScopes(r) { calls++; return binding.runtimeStore.discoverScopes(r); },
      async readInspection(r) { calls++; return binding.runtimeStore.readInspection(r); } });
    assert.deepEqual(Object.keys(f.registrations.gateway).sort(), ["observational-memory.inspect", "observational-memory.status"]);
    for (const { options } of Object.values(f.registrations.gateway) as any[]) assert.deepEqual(options, { scope: "operator.write", profileAccess: "required", sessionAccess: { mode: "write" } });
    const a = authority(), status = invoke(f, "status", { sessionAccessAuthority: a }); await status.promise;
    assert.equal(status.replies.length, 1); assert.equal(status.replies[0].ok, true); assert.ok(a.checks >= 3);
    const local = status.replies[0].payload.local;
    assert.deepEqual(local.service, { state: "not-started", work: { availability: "unavailable" } }); assert.equal(local.telemetry.state, "disabled");
    assert.ok(Object.isFrozen(local)); assert.equal(f.lookups.length, 0); assert.equal(calls, 0);
    const inspected = invoke(f); await inspected.promise; assert.equal(inspected.replies[0].payload.status, "no_existing_memory");
    assert.deepEqual(await readdir(f.stateRoot), []); assert.equal(calls, 0);
    assert.equal(f.registrations.toolRegistrations.length, 2, "no operator model tool added");
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("inspection rejects missing, malformed, read-only and write-only admin metadata before source or store work", async () => {
  const f = await captureFixture(); let calls = 0;
  try {
    const binding = loadNativeBinding(addonPath);
    registered(f, { ...binding.runtimeStore, async discoverScopes(r) { calls++; return binding.runtimeStore.discoverScopes(r); },
      async readInspection(r) { calls++; return binding.runtimeStore.readInspection(r); } });
    const clients: unknown[] = [undefined, null, {}, { connect: {} }, ...[undefined, null, "operator.admin", {}, [],
      ["operator.read"], ["operator.write"], ["operator.read", "operator.write"], ["operator.admin", 1],
      ["operator.admin.extra"], ["operator.admin", , "operator.write"]].map(scopes => ({ connect: { scopes } }))];
    for (const client of clients) for (const method of ["inspect", "status"]) {
      const a = authority(), result = invoke(f, method, { client, sessionAccessAuthority: a }); await result.promise;
      assert.equal(result.replies[0].ok, false); assert.equal(result.replies[0].payload, undefined); assert.equal(a.checks, 0);
    }
    assert.equal(calls, 0); assert.equal(f.lookups.length, 0); assert.deepEqual(await readdir(f.stateRoot), []);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("registered inspection refuses malformed parameters, exact target mismatch, sandbox and missing/expired host authority before store work", async () => {
  const f = await captureFixture(); try {
    registered(f);
    const malformed = [undefined, {}, { sessionKey: activation.sessionKey, sessionId: "old" }, { sessionKey: activation.sessionKey, path: "/tmp/private" },
      { sessionKey: activation.sessionKey, agentId: "other" }, { sessionKey: "agent:main:other" }, { sessionKey: "x".repeat(1025) }];
    for (const params of malformed) { const result = invoke(f, "inspect", { params }); await result.promise; assert.equal(result.replies[0].ok, false); }
    for (const a of [undefined, {}, { ...authority(), sandboxRequired: true }, { ...authority(), sandboxRequired: undefined },
      { ...authority(), live: false }, { ...authority(), target: { ...activation, sessionId: undefined } }]) {
      const result = invoke(f, "inspect", { sessionAccessAuthority: a }); await result.promise; assert.equal(result.replies[0].ok, false);
    }
    const aborted = new AbortController(); aborted.abort(); const result = invoke(f, "status", { signal: aborted.signal }); await result.promise;
    assert.equal(result.replies[0].ok, false); assert.equal(f.lookups.length, 0); assert.deepEqual(await readdir(f.stateRoot), []);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("registered inspection returns every existing generation sequentially through metadata-only foreground access, never worker activity", async () => {
  const f = await captureFixture(); try {
    const binding = loadNativeBinding(addonPath); let activeReads = 0, maxReads = 0, reads = 0, model = 0;
    f.api.runtime.agent.runEmbeddedAgent = () => { model++; throw Error("not authorized"); };
    registered(f, { ...binding.runtimeStore, async readInspection(r) { reads++; maxReads = Math.max(maxReads, ++activeReads); try { return await binding.runtimeStore.readInspection(r); } finally { activeReads--; } } });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    const turn = f.turn("second"); turn.admission.generation = turn.terminal.generation = "second-generation"; await engine.commitTurn(turn);
    const result = invoke(f, "inspect", { params: { sessionKey: activation.sessionKey, agentId: activation.agentId } }); await result.promise;
    assert.equal(result.replies[0].ok, true); const payload = result.replies[0].payload;
    assert.equal(payload.catalog.length, 2); assert.equal(reads, 2); assert.equal(maxReads, 1); assert.equal(model, 0);
    assert.equal(payload.coverage.historicalBackfill, "not_implemented"); assert.equal(payload.coverage.indexReadiness, "not_assessed");
    for (const snapshot of payload.catalog) { assert.deepEqual(snapshot.checkpoint, { start: "0", current: "0" }); assert.equal(snapshot.observer.lastRecordCount, null); assert.equal(snapshot.activeObservations, 0); }
    assert.ok(!JSON.stringify(payload).includes("accepted é")); assert.equal(payload.local.service.state, "not-started");
    const attached = await createSessionAccess(activation, { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => binding.runtimeStore });
    assert.equal(attached.status, "attached"); if (attached.status !== "attached") throw Error();
    const scope = (await attached.binding.discoverScopes())[0]; assert.throws(() => attached.binding.forInspectionScope(scope)); await attached.binding.dispose();
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

for (const change of ["authority", "admin-removed", "unchanged-admin", "session", "policy", "storage", "second-scope-refusal"] as const) test(`inspection withholds the whole catalog on ${change}`, async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); try {
    const binding = loadNativeBinding(addonPath); let reads = 0;
    registered(f, { ...binding.runtimeStore, async readInspection(r) {
      const result = await binding.runtimeStore.readInspection(r);
      if (++reads === 1) { issued.release(); await release.promise; }
      if (change === "second-scope-refusal" && reads === 2) return { wireVersion: 2, status: "error", code: "TOO_LARGE" };
      return result;
    } });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    if (change === "second-scope-refusal") { const turn = f.turn("other"); turn.admission.generation = turn.terminal.generation = "other"; await engine.commitTurn(turn); }
    const client = { connect: { scopes: ["operator.admin", "operator.write"] } };
    const a = authority(), result = invoke(f, "inspect", { client, sessionAccessAuthority: a }); await issued.promise;
    if (change === "authority") a.live = false; // Initial admin metadata is unchanged; native role-policy currentness refuses.
    if (change === "admin-removed") client.connect.scopes = ["operator.write"];
    if (change === "session") f.setSession("replacement");
    if (change === "policy") f.cfg.plugins.entries["observational-memory"].enabled = false;
    if (change === "storage") {
      // The public placement stays the same while its immutable archive binding changes.
      const names = await readdir(f.stateRoot, { recursive: true });
      const identity = names.find(n => n.endsWith("source-store-binding.json")); assert.ok(identity);
      const path = `${f.stateRoot}/${identity}`, saved = JSON.parse(await readFile(path, "utf8")); saved.nativeStoreId = "foreign"; await writeFile(path, JSON.stringify(saved));
    }
    release.release(); await result.promise;
    assert.equal(result.replies.length, 1); assert.equal(result.replies[0].ok, change === "unchanged-admin");
    if (change !== "unchanged-admin") assert.equal(result.replies[0].payload, undefined);
    assert.ok(!JSON.stringify(result.replies).includes("private authority details"));
  } finally { release.release(); await f.registrations.dispose?.(); await f.clean(); }
});

for (const mode of ["delete", "failed-delete", "key", "dispose", "abort", "reset"] as const) test(`inspection lifecycle joins held reads and handles ${mode} without late publication`, async () => {
  const f = await captureFixture(), issued = gate(), release = gate(), retiring = gate(), releaseRetirement = gate();
  try {
    const binding = loadNativeBinding(addonPath); let hold = true, retired = 0, reads = 0;
    registered(f, { ...binding.runtimeStore,
      async readInspection(r) { reads++; const result = await binding.runtimeStore.readInspection(r); if (hold) { issued.release(); await release.promise; } return result; },
      async retireLocator(r) { retired++; retiring.release(); await releaseRetirement.promise; if (mode === "failed-delete") throw Error("private retirement"); return binding.runtimeStore.retireLocator(r); },
    });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    const cancellation = new AbortController(), result = invoke(f, "inspect", { signal: cancellation.signal }); await issued.promise;
    let cleanup: Promise<unknown> = Promise.resolve(), joined = false;
    if (mode === "delete" || mode === "failed-delete") cleanup = f.registrations.session_end({ reason: "deleted", sessionKey: activation.sessionKey, sessionId: activation.sessionId }, activation);
    if (mode === "key") cleanup = f.registrations.lifecycle.cleanup({ reason: "disable", sessionKey: activation.sessionKey });
    if (mode === "dispose") cleanup = f.registrations.dispose();
    if (mode === "abort") cancellation.abort();
    if (mode === "reset") cleanup = f.registrations.lifecycle.cleanup({ reason: "reset", sessionKey: activation.sessionKey });
    const settling = cleanup.then(() => { joined = true; }, () => { joined = true; });
    await Promise.resolve();
    if (["delete", "failed-delete", "key", "dispose"].includes(mode)) assert.equal(joined, false);
    assert.equal(retired, 0);
    if (mode === "reset") { await settling; assert.equal(joined, true); }
    release.release(); await result.promise;
    assert.equal(result.replies[0].ok, mode === "reset");
    if (mode === "delete" || mode === "failed-delete") {
      await retiring.promise; const blocked = invoke(f); await blocked.promise; assert.equal(blocked.replies[0].ok, false); assert.equal(reads, 1);
      releaseRetirement.release();
    }
    await settling; hold = false;
    if (mode === "delete" || mode === "failed-delete" || mode === "dispose") { const blocked = invoke(f); await blocked.promise; assert.equal(blocked.replies[0].ok, false); }
    if (mode !== "dispose") {
      f.setSession("replacement"); await engine.commitTurn(f.turn("replacement", "replacement"));
      const replacement = invoke(f, "inspect", { sessionAccessAuthority: authority({ ...activation, sessionId: "replacement" }) }); await replacement.promise;
      assert.equal(replacement.replies[0].ok, true);
    }
  } finally { release.release(); releaseRetirement.release(); await f.registrations.dispose?.(); await f.clean(); }
});
