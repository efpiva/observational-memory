import assert from "node:assert/strict";
import { readdir, readFile } from "node:fs/promises";
import { omConfigSchema } from "./config.ts";
import { createTelemetry } from "./telemetry.ts";
import type { DiagnosticSink } from "@efpiva/observational-memory/diagnostics";
import { collector, decodeExport, exportedSpans } from "./telemetry-test-fixture.ts";
import { test } from "node:test";
import definition, { registerCapturePlugin } from "./index.ts";
import { actualStore, addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { createRuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { hostScheduler } from "./service-test-scheduler.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { STAGE_TOOL_NAMES, MAINTENANCE_TOOL_NAMES } from "./workers.ts";
import { createStageDriver } from "./stage-driver.ts";
import type { RegistrationDependencies } from "./index.ts";
import type { StageWorkerRefusalDetail } from "./stage-publication.ts";
const actualBinding = () => loadNativeBinding(addonPath);

test("manifest retains the existing complete default-off config schema", async () => {
  const manifest = JSON.parse(await readFile(new URL("../openclaw.plugin.json", import.meta.url), "utf8"));
  assert.equal(manifest.id, definition.id); assert.equal(manifest.kind, "context-engine");
  assert.deepEqual(manifest.configSchema, omConfigSchema);
});
test("registration is synchronous, captures receivers and registers service/engine/lifecycle together", async () => {
  const f = await captureFixture(), recovery = gate();
  try {
    let loaded = 0, accounting = 0;
    const binding = actualBinding();
    const result = registerCapturePlugin(f.api, { environment: target,
      loadBinding: () => ({ ...binding,
        async renderCurrentMemory(input) { accounting++; return binding.renderCurrentMemory(input); },
        async selectMemoryOrientation(input) { accounting++; return binding.selectMemoryOrientation(input); },
        runtimeStore: { ...binding.runtimeStore,
        async readActiveMemorySnapshot(r) { accounting++; return binding.runtimeStore.readActiveMemorySnapshot(r); },
        async discoverScopes(r) { await recovery.promise; return binding.runtimeStore.discoverScopes(r); },
      } }), async loadSdk() { loaded++; return f.sdk; } });
    assert.equal(result, undefined); assert.equal(loaded, 0);
    assert.deepEqual(Object.keys(f.registrations).sort(), ["agent_turn_prepare", "before_message_write", "dispose", "engine", "gateway", "lifecycle", "llm_input", "model_call_ended", "model_call_started", "recall", "service", "session_end", "toolRegistrations", "tools"]);
    assert.deepEqual(f.registrations.tools.options.names, [...STAGE_TOOL_NAMES,...MAINTENANCE_TOOL_NAMES]);
    assert.equal(f.registrations.tools.factory({}), null);
    assert.equal(f.registrations.toolRegistrations.length, 2);
    const manifest = JSON.parse(await readFile(new URL("../openclaw.plugin.json", import.meta.url), "utf8"));
    const registeredNames: string[] = f.registrations.toolRegistrations.flatMap((registration: { options: { names: string[] } }) => registration.options.names);
    assert.equal(new Set(registeredNames).size, registeredNames.length, "production tool names must be unique across registrations");
    assert.equal(new Set(manifest.contracts.tools).size, manifest.contracts.tools.length, "manifest tool names must be unique");
    assert.deepEqual([...registeredNames].sort(), [...manifest.contracts.tools].sort());
    assert.equal(f.registrations.recall.factory.contextVersion, 2);
    assert.deepEqual(f.registrations.recall.options, { optional: true, names: ["om_recall"] });
    assert.equal(f.registrations.recall.factory.create({}), null);
    assert.equal(f.registrations.recall.factory.create({ agentId: "om-worker", sessionId: "worker", sessionKey: "agent:om-worker:worker", assertInvocationCurrent() {}, assertCompleteResult(_text: string) {} }), null);
    assert.equal(f.registrations.engine.id, "observational-memory");
    const engine = f.registrations.engine.factory();
    assert.deepEqual(engine.info.transcriptSemantics, {
      currentTurnFence: "before-current-turn-entry-v1",
      turnAdvancementIdempotency: "atomic-idempotent-v1",
    });
    assert.equal(f.registrations.service.apiVersion, 2);
    await f.registrations.service.start({ stateDir: f.stateRoot, scheduler: hostScheduler().scheduler });
    assert.deepEqual(await readdir(f.stateRoot), []);
    const turn = f.turn();
    assert.deepEqual(await engine.ingest({ ...turn, message: turn.messages[0] }), { ingested: false });
    await engine.afterTurn(turn);
    const assembled = await engine.assemble(turn);
    assert.equal(assembled.messages, turn.messages); assert.ok(assembled.estimatedTokens > 0);
    assert.equal(f.lookups.length, 0); assert.deepEqual(await readdir(f.stateRoot), []);
    const abortSignal = new AbortController().signal;
    const compact = { sessionKey: turn.sessionKey, sessionId: turn.sessionId, abortSignal, runtimeContext: { caller: true } };
    assert.equal(await engine.compact(compact), compact);
    assert.deepEqual(await engine.commitTurn(turn), { status: "committed" });
    await engine.dispose();
    assert.deepEqual(await engine.commitTurn(turn), { status: "duplicate" }, "engine disposal cannot retire or close the service");
    const closing = f.registrations.lifecycle.cleanup({ reason: "disable" }); recovery.release(); await closing;
    await assert.rejects(engine.commitTurn(turn));
    await f.registrations.dispose();
    assert.equal(accounting, 0, "injection/registration and foreground capture do not perform accounting");
  } finally { const stopped = f.registrations.dispose?.(); recovery.release(); await stopped; await f.clean(); }
});
for (const failRetirement of [false, true]) test(`production exact deletion closes idle and active recall admission before ${failRetirement ? "failed" : "successful"} retirement`, async () => {
  const f = await captureFixture(), issued = gate(), release = gate(), retiring = gate(), releaseRetirement = gate();
  try {
    const binding = actualBinding(), store = binding.runtimeStore; let retired = 0, hold = false, reads = 0;
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk,
      loadBinding: () => ({ ...binding, runtimeStore: { ...store,
        async readSourceBound(request) { reads++; const result = await store.readSourceBound(request); if (hold) { issued.release(); await release.promise; } return result; },
        async retireLocator(request) {
          retired++; retiring.release(); await releaseRetirement.promise;
          if (failRetirement) throw new Error("synthetic retirement failure before storage effect");
          return store.retireLocator(request);
        },
      } }) });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    const attached = await createSessionAccess(activation, { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
    if (attached.status !== "attached") assert.fail();
    let sourceId: string;
    try {
      const scope = (await attached.binding.discoverScopes())[0], input = await attached.binding.forScope(scope).prepareObserver(); assert.ok(input);
      sourceId = input.messages[0].binding.source.entryId;
      assert.equal((await store.commitObserver({ databasePath: attached.binding.identity.databasePath, scope, input, batchId: "index-observer", records: [{ id: "observation", text: "admitted index evidence", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }] })).status, "ok");
    } finally { await attached.binding.dispose(); }
    // Host identity and guards intentionally remain current throughout deletion.
    const context = { ...activation, assertInvocationCurrent() {}, assertCompleteResult(_text: string) {} };
    const actor = f.registrations.recall.factory.create(context)[0];
    // Worker tools remain unavailable to ordinary actors, and no memoryAudience
    // is supplied or needed by the explicitly approved standalone policy.
    assert.equal(f.registrations.tools.factory(activation), null);
    const result = JSON.parse((await actor.execute("successful-read", { id: sourceId! })).content[0].text);
    assert.equal(result.complete, true); assert.equal(result.nodes[0].rawJson, JSON.stringify(f.turn().messages[0]));
    hold = true;
    const active = f.registrations.recall.factory.create(context)[0];
    const pending = active.execute("read", { id: sourceId! }), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await issued.promise;
    const deleting = f.registrations.session_end({ reason: "deleted", sessionKey: activation.sessionKey, sessionId: activation.sessionId }, activation);
    const deletionOutcome = failRetirement ? assert.rejects(deleting, /^Error: OM_CAPTURE_REFUSED$/) : deleting;
    assert.equal(retired, 0, "retirement waits for already-issued recall work");
    release.release(); await rejected; await retiring.promise;
    assert.equal(retired, 1);
    await assert.rejects(actor.execute("idle-during-retirement", { id: sourceId! }), /^Error: om_recall_refused$/);
    assert.equal(f.registrations.recall.factory.create(context), null, "exact deleted identity cannot create a new descriptor while retirement is pending");
    assert.equal(reads, 2, "no read was admitted outside deletion's join snapshot");
    releaseRetirement.release(); await deletionOutcome;
    await assert.rejects(actor.execute("deleted", { id: sourceId! }), /^Error: om_recall_refused$/);
    assert.equal(f.registrations.recall.factory.create(context), null, "settled or failed retirement cannot reopen admission");
    assert.equal(reads, 2);
    // Exact revocation must not ban a replacement under the same logical key.
    hold = false; f.setSession("replacement");
    assert.deepEqual(await engine.commitTurn(f.turn("replacement-accepted", "replacement")), { status: "committed" });
    const replacement = f.registrations.recall.factory.create({ ...context, sessionId: "replacement" }); assert.ok(replacement);
    const missing = JSON.parse((await replacement[0].execute("replacement", { id: sourceId! })).content[0].text);
    assert.equal(missing.status, "missing");
  } finally { release.release(); releaseRetirement.release(); await f.registrations.dispose?.(); await f.clean(); }
});

test("owned engine preserves public native guidance with unchanged run context and worker assembly stays raw", async () => {
  const f = await captureFixture();
  try {
    const contexts: unknown[] = [];
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding, loadSdk: async () => f.sdk,
      loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition(context) { contexts.push(context); return "native workspace memory guidance"; } }) });
    const engine = f.registrations.engine.factory(); assert.equal(engine.info.ownsCompaction, true);
    const availableTools = new Set(["om_recall"]), params = { ...f.turn(), availableTools, citationsMode: "off" };
    const raw = await engine.assemble(params);
    assert.equal(raw.messages, params.messages); assert.equal(raw.systemPromptAddition, "native workspace memory guidance");
    assert.deepEqual(contexts, [{ availableTools, citationsMode: "off", agentSessionKey: params.sessionKey }]);
    assert.equal((contexts[0] as any).availableTools, availableTools);
    const before = f.lookups.length;
    const worker = { sessionKey: "agent:om-worker:dedicated", sessionId: "helper", messages: [{ role: "user", content: "helper raw" }] };
    const result = await engine.assemble(worker);
    assert.equal(result.messages, worker.messages); assert.equal(result.systemPromptAddition, undefined);
    assert.equal(f.lookups.length, before); assert.equal(contexts.length, 1);
    await engine.dispose(); await assert.rejects(engine.assemble(params));
    // There is no native memory capability-slot registration.
    assert.equal(f.registrations.memory, undefined);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

for (const failRetirement of [false, true]) test(`production exact deletion joins projection reads and ${failRetirement ? "failed" : "successful"} retirement never reopens admission`, async () => {
  const f = await captureFixture(), issued = gate(), release = gate(), retiring = gate(), releaseRetirement = gate();
  try {
    const binding = actualBinding(), store = binding.runtimeStore; let holding = true, retired = 0;
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding: () => ({ ...binding, runtimeStore: { ...store,
      async readProjectionState(r) { const result = await store.readProjectionState(r); if (holding) { issued.release(); await release.promise; } return result; },
      async retireLocator(r) { retired++; retiring.release(); await releaseRetirement.promise; if (failRetirement) throw Error("retirement failed"); return store.retireLocator(r); },
    } }) });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    const active = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    const pending = engine.compact(active), rejected = assert.rejects(pending);
    await issued.promise;
    const deleting = f.registrations.session_end({ reason: "deleted", sessionKey: active.sessionKey, sessionId: active.sessionId }, active);
    const deletion = failRetirement ? assert.rejects(deleting) : deleting;
    assert.equal(retired, 0); release.release(); await rejected; await retiring.promise;
    const before = f.lookups.length;
    await assert.rejects(engine.compact(active)); assert.equal(f.lookups.length, before);
    releaseRetirement.release(); await deletion;
    await assert.rejects(engine.compact(active)); assert.equal(f.lookups.length, before);
    holding = false; f.setSession("replacement");
    const replacement = { ...active, sessionId: "replacement" };
    assert.equal(await engine.compact(replacement), replacement);
  } finally { release.release(); releaseRetirement.release(); await f.registrations.dispose?.(); await f.clean(); }
});

for (const close of ["exact deletion", "key cleanup", "plugin disposal"] as const)
  for (const result of ["fulfillment", "rejection"] as const)
    test(`PRJ-001 production ${close} does not join held native ${result}`, async () => {
      const f = await captureFixture(), entered = gate(), release = gate();
      const binding = actualBinding(), store = binding.runtimeStore;
      let retired = 0, nativeSettled = false, closing: Promise<unknown> | undefined;
      let outcome: Promise<unknown> | undefined;
      async function deadline<T>(promise: Promise<T>): Promise<T> {
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          return await Promise.race([promise, new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(Error(`deadline: ${close}`)), 2000);
          })]);
        } finally { clearTimeout(timer); }
      }
      try {
        registerCapturePlugin(f.api, { environment: target,
          loadBinding: () => ({ ...binding, runtimeStore: { ...store, async retireLocator(r) {
            retired++; return store.retireLocator(r);
          } } }), loadSdk: async () => ({ ...f.sdk, async delegateCompactionToRuntime(p) {
            assert.equal(p, params); entered.release(); await release.promise; nativeSettled = true;
            if (result === "rejection") throw Error("late native rejection");
            return { ok: true, compacted: false };
          } }),
        });
        const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
        const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
        const params = { ...activation, abortSignal: new AbortController().signal, runtimeContext: { ...activation } };
        const pending = engine.compact(params);
        outcome = pending.then(() => assert.fail("closed native callback returned"), (error: unknown) => error);
        await deadline(entered.promise);
        closing = close === "exact deletion"
          ? f.registrations.session_end({ reason: "deleted", sessionKey: activation.sessionKey, sessionId: activation.sessionId }, activation)
          : close === "key cleanup" ? f.registrations.lifecycle.cleanup({ reason: "disable", sessionKey: activation.sessionKey })
            : f.registrations.dispose();
        await deadline(closing!);
        assert.equal(nativeSettled, false, "archive/lifecycle join precedes native release");
        assert.equal(retired, close === "exact deletion" ? 1 : 0);
        assert.equal(params.abortSignal.aborted, false);
      } finally {
        release.release();
        try { await Promise.all([outcome, closing]); }
        finally { await f.registrations.dispose?.(); await f.clean(); }
      }
      assert.match(String(await outcome), /^Error: OM_PROJECTION_UNAVAILABLE$/);
    });

test("registration forwards sanitized checkpoint and capture diagnostics through its captured logger before binding creation", async () => {
  const f = await captureFixture();
  try {
    const warnings: string[] = [];
    const logger = { warn(message: string) { assert.equal(this, logger); warnings.push(message); } };
    (f.api as any).logger = logger;
    let runtime: ReturnType<typeof createRuntimeStore> | undefined;
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding(sink) {
      assert.equal(typeof sink, "function");
      const runtimeStore = createRuntimeStore((wire, callback) => {
        const operation = JSON.parse(wire).command.operation;
        const site = operation === "capture" ? "capture_execution" : "reader_acquisition";
        callback?.(JSON.stringify({ version: 1, layer: "native", operation, site, sqliteCode: 5, private: "SQL/path/content" }));
        callback?.(JSON.stringify({ version: 1, layer: "native", operation, site, sqliteCode: null }));
        return JSON.stringify({ wireVersion: 2, status: "error", code: "STORAGE_FAILURE" });
      }, sink);
      runtime = runtimeStore;
      return { ...actualBinding(), runtimeStore };
    } });
    const request = { databasePath: "/synthetic/memory.sqlite", scope: { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" } };
    assert.deepEqual(await runtime!.readCheckpoint(request), { wireVersion: 2, status: "error", code: "STORAGE_FAILURE" });
    const { agentId, nativeStoreId, sessionKey, sessionId, nativeGeneration } = request.scope;
    const anchor = { agentId, nativeStoreId, sessionKey, sessionId, nativeGeneration, entryId: "entry", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null };
    assert.deepEqual(await runtime!.capture({ ...request, captureFormat: "delivered-messages-json-v1", messagesJson: "[]", target: {
      advancementId: "A", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "turn", role: "user" }, terminal: anchor,
      deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: "0".repeat(64) },
    } }), { wireVersion: 2, status: "error", code: "STORAGE_FAILURE" });
    assert.deepEqual(warnings.map(line => { assert.ok(line.startsWith("OM_STORE_DIAGNOSTIC ")); return JSON.parse(line.slice("OM_STORE_DIAGNOSTIC ".length)); }), [
      { version: 1, layer: "native", operation: "read_checkpoint", site: "reader_acquisition", sqliteCode: null },
      { version: 1, layer: "typescript", operation: "read_checkpoint", site: "reply_refused", code: "STORAGE_FAILURE" },
      { version: 1, layer: "native", operation: "capture", site: "capture_execution", sqliteCode: null },
      { version: 1, layer: "typescript", operation: "capture", site: "reply_refused", code: "STORAGE_FAILURE" },
    ]);
    assert.ok(warnings.every(line => !line.includes("private") && !line.includes("SQL/path/content")));
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

for (const throwing of [false, true]) test(`registration createDrive forwards worker detail through captured ${throwing ? "throwing" : "receiving"} logger without publication`, async () => {
  const f = await captureFixture(), transport = hostScheduler(false), warnings: string[] = [], outcomes: string[] = [];
  let commits = 0, diagnostic: Parameters<NonNullable<RegistrationDependencies["createDrive"]>>[0]["diagnostic"] | undefined;
  try {
    const logger = { warn(line: string) { assert.equal(this, logger); warnings.push(line); if (throwing) throw Error("SECRET-LOGGER"); } };
    (f.api as any).logger = logger;
    const binding = actualBinding(), store = binding.runtimeStore;
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk,
      loadBinding: () => ({ ...binding, runtimeStore: { ...store,
        async commitObserver(request) { commits++; return store.commitObserver(request); },
        async commitReflector(request) { commits++; return store.commitReflector(request); },
      } }),
      createDrive(context) {
        diagnostic = context.diagnostic;
        const drive = createStageDriver({ binding: context.binding, diagnostic: context.diagnostic,
          workers: { async runStage() { return { status: "error", code: "UNCLEAN_TERMINAL" }; } } });
        return async input => { const outcome = await drive(input); outcomes.push(outcome); return outcome; };
      } });
    await f.registrations.service.start({ scheduler: transport.scheduler });
    await f.registrations.engine.factory().commitTurn({ ...f.turn(), messages: [{ role: "user", content: "synthetic supported source" }, { role: "assistant", content: [{ type: "text", text: "synthetic answer" }] }] });
    await transport.jobs[0].run(); await transport.jobs[1].run();
    assert.deepEqual(outcomes, ["failed"]); assert.equal(commits, 0);
    assert.equal(warnings.length, 1); assert.ok(warnings[0].startsWith("OM_STAGE_WORKER_REFUSED "), warnings[0]);
    const detail = JSON.parse(warnings[0].slice("OM_STAGE_WORKER_REFUSED ".length));
    assert.equal(detail.workerCode, "UNCLEAN_TERMINAL"); assert.equal(detail.stage, "observer"); assert.equal(detail.branch, "error_result");
    assert.match(detail.dispatchCorrelation, /^om-stage-dispatch-v1-sha256:[a-f0-9]{64}$/);
    assert.ok(warnings[0].length < 512); assert.ok(!warnings[0].includes("\n"));
    // Overrides cannot bypass the logging allowlist or stringify arbitrary objects.
    diagnostic!("OM_STAGE_WORKER_REFUSED", { ...detail, workerCode: "SECRET-CODE", draftStatus: "SECRET-STATUS", payload: "SECRET-PAYLOAD",
      toJSON() { throw Error("SECRET-SERIALIZER"); } } as unknown as StageWorkerRefusalDetail);
    const sanitized = JSON.parse(warnings[1].slice("OM_STAGE_WORKER_REFUSED ".length));
    assert.equal(sanitized.workerCode, "unrecognized"); assert.equal(sanitized.draftStatus, "unrecognized");
    const malformed = { ...detail, get branch() { return assert.fail("logger invoked diagnostic getter"); } };
    diagnostic!("OM_STAGE_WORKER_REFUSED", malformed);
    diagnostic!("OM_STAGE_WORKER_REFUSED", { ...detail, dispatchCorrelation: "SECRET-CORRELATION" });
    diagnostic!("OM_STAGE_WORKER_REFUSED", { ...detail, resultStatus: "SECRET-STATUS" });
    diagnostic!("OM_STAGE_DRIVER_FAILED", detail);
    assert.deepEqual(warnings.slice(2), ["OM_STAGE_WORKER_REFUSED", "OM_STAGE_WORKER_REFUSED", "OM_STAGE_WORKER_REFUSED", "OM_STAGE_DRIVER_FAILED"]);
    assert.ok(warnings.every(line => !line.includes("SECRET"))); assert.equal(commits, 0);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("registration binds reset diagnostics to the host logger without exposing failure contents", async () => {
  const f = await captureFixture(), recovery = gate();
  try {
    const warnings: string[] = [];
    const logger = { warn(code: string) { assert.equal(this, logger); warnings.push(code); } };
    (f.api as any).logger = logger;
    const store = actualStore();
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk,
      loadBinding: () => ({ ...actualBinding(), runtimeStore: { ...store,
        // This is a reset/logger witness, not a promise that zero-wait SQLite
        // writes always win against concurrent recovery reads.
        async discoverScopes(r) { await recovery.promise; return store.discoverScopes(r); },
        async resetLocator() { throw new Error("protected storage contents"); },
      } }) });
    const engine = f.registrations.engine.factory(); await engine.commitTurn(f.turn());
    await f.registrations.session_end({ reason: "reset", sessionKey: "agent:main:main", sessionId: "old" },
      { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" });
    assert.deepEqual(warnings.filter(code => code === "OM_RESET_FAILED"), ["OM_RESET_FAILED"]);
    assert.ok(warnings.every(code => /^OM_[A-Z_]+$/.test(code)));
    assert.deepEqual(await engine.commitTurn(f.turn("after-reset")), { status: "committed" });
  } finally {
    const stopped = f.registrations.dispose?.(); recovery.release(); await stopped; await f.clean();
  }
});
test("live-only default and explicit false reach normal native initialization without a backfill path", async () => {
  const f = await captureFixture();
  try {
    for (const backfill of [undefined, { enabled: false }]) {
      f.api.pluginConfig.backfill = backfill;
      const reached = Error("synthetic native-loader sentinel"), effects: string[] = [];
      assert.throws(() => registerCapturePlugin(f.api, { environment: target,
        createTelemetry(enabled) { assert.equal(enabled, false); effects.push("telemetry"); return {} as ReturnType<typeof createTelemetry>; },
        loadBinding() { effects.push("native-loader"); throw reached; },
        loadSdk() { assert.fail("SDK loading during registration"); },
        createDrive() { assert.fail("drive construction after failed native initialization"); },
      }), error => error === reached);
      assert.deepEqual(effects, ["telemetry", "native-loader"]);
      assert.deepEqual(f.registrations, {}); assert.deepEqual(f.lookups, []);
      assert.deepEqual(await readdir(f.stateRoot), []);
    }
  } finally { await f.clean(); }
});

test("backfill opt-in refuses before any profile/host/native/registration effects or drive override", () => {
  const effects: string[] = [];
  const api = new Proxy({ id: "observational-memory", pluginConfig: {
    enabled: true, worker: { agentId: "om-worker", sourceAgentIds: ["main"] }, backfill: { enabled: true },
  } }, { get(target, key) {
    if (key === "id" || key === "pluginConfig") return target[key];
    effects.push(String(key)); throw Error("unexpected host access");
  } });
  const dependencies = new Proxy({ createDrive() { assert.fail("drive override bypassed backfill readiness"); } }, {
    get(_target, key) { effects.push(`dependency:${String(key)}`); throw Error("unexpected dependency access"); },
  });
  for (const register of [() => definition.register(api), () => registerCapturePlugin(api),
    () => registerCapturePlugin(api, dependencies)]) {
    assert.throws(register, /^Error: OM_BACKFILL_NOT_READY$/);
    assert.deepEqual(effects, []);
  }
});

test("disabled nested backfill opt-in is inert while invalid config still refuses before host effects", () => {
  const effects: string[] = [];
  function api(pluginConfig: unknown) {
    return new Proxy({ id: "observational-memory", pluginConfig }, { get(target, key) {
      if (key === "id" || key === "pluginConfig") return target[key];
      effects.push(String(key)); throw Error("unexpected host access");
    } });
  }
  for (const input of [undefined, { backfill: { enabled: true } }, { enabled: undefined, backfill: { enabled: true } },
    { enabled: false, backfill: { enabled: true } }]) assert.equal(definition.register(api(input)), undefined);
  for (const input of [{ enabled: false, backfill: { enabled: "true" } }, { enabled: false, backfill: { enabled: null } },
    { enabled: true, backfill: { enabled: true } }, { enabled: false, backfill: { enabled: true, unexpected: "private detail" } }]) {
    assert.throws(() => definition.register(api(input)), /^Error: OM_CAPTURE_REFUSED$/);
  }
  assert.deepEqual(effects, []);
});

test("disabled and unsupported registration has no native loading or registration effects", async () => {
  const f = await captureFixture();
  try {
    f.api.pluginConfig = undefined;
    assert.equal(definition.register(f.api), undefined); assert.deepEqual(f.registrations, {});
    f.api.pluginConfig = { enabled: true, worker: { agentId: "om-worker", sourceAgentIds: ["main"] } };
    f.api.runtime.agent.session.resolveStorePath = undefined;
    assert.throws(() => registerCapturePlugin(f.api, { environment: target, loadBinding() { assert.fail("native loading before selection"); } }));
    assert.deepEqual(f.registrations, {}); assert.deepEqual(await readdir(f.stateRoot), []);
  } finally { await f.clean(); }
});
test("turn-start synchronously snapshots context only and optional guard never enters background work", async () => {
  const f = await captureFixture(), transport = hostScheduler(false), warnings: string[] = [];
  let loaded = 0, guardCalls = 0, guardLive = true;
  try {
    (f.api as any).logger = { warn(code: string) { warnings.push(code); } };
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding, async loadSdk() { loaded++; return f.sdk; } });
    const hook = f.registrations.agent_turn_prepare; assert.equal(typeof hook, "function");
    await f.registrations.service.start({ scheduler: transport.scheduler });
    const event = new Proxy({}, { get() { assert.fail("event read"); }, ownKeys() { assert.fail("event enumeration"); } });
    const context = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    assert.equal(hook(event, context), undefined); assert.equal(loaded, 0); assert.equal(transport.jobs.length, 1);
    context.sessionId = "caller-mutation"; await transport.jobs[0].run();
    assert.equal((f.lookups[0] as any).sessionKey, "agent:main:main");
    const guarded = { ...context, sessionId: "old", hookInvocation: { assertActive() {
      assert.equal(this, guarded.hookInvocation); guardCalls++; if (!guardLive) throw Error("private expired guard");
    } } };
    assert.equal(hook(event, guarded), undefined); assert.equal(guardCalls, 1); assert.equal(transport.jobs.length, 2);
    guardLive = false; await transport.jobs[1].run(); assert.equal(guardCalls, 1, "background runs under its own current checks");
    assert.equal(hook(event, guarded), undefined); assert.equal(transport.jobs.length, 2);
    assert.deepEqual(warnings, ["OM_SOURCE_ACTIVATION_REFUSED"]);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});
test("turn-start ignores nonsources and refuses malformed context without lookup, file or SDK effects", async () => {
  const f = await captureFixture(), transport = hostScheduler(false), warnings: string[] = []; let loaded = 0, accessed = false;
  try {
    (f.api as any).logger = { warn(code: string) { warnings.push(code); } };
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding, async loadSdk() { loaded++; return f.sdk; } });
    await f.registrations.service.start({ scheduler: transport.scheduler });
    const hook = f.registrations.agent_turn_prepare, source = { agentId: "main", sessionId: "old", sessionKey: "agent:main:main" };
    for (const context of [undefined, {}, { sessionId: "old", sessionKey: source.sessionKey }, { ...source, agentId: "foreign" },
      { agentId: "om-worker" }, { ...source, sessionKey: "agent:om-worker:dedicated" }, { ...source, trigger: "memory" }]) assert.equal(hook({}, context), undefined);
    assert.deepEqual(warnings, []);
    for (const context of [{ ...source, sessionId: "" },
      Object.defineProperty({ ...source }, "agentId", { get() { accessed = true; return "main"; } }),
      new Proxy(source, { getOwnPropertyDescriptor() { accessed = true; throw Error("private trap"); } }),
      { ...source, hookInvocation: {} }, { ...source, get hookInvocation() { accessed = true; return {}; } }]) assert.equal(hook({}, context), undefined);
    assert.equal(accessed, false); assert.deepEqual(warnings, Array(5).fill("OM_SOURCE_ACTIVATION_REFUSED"));
    assert.equal(transport.jobs.length, 0); assert.equal(loaded, 0); assert.equal(f.lookups.length, 0);
    assert.deepEqual(await readdir(f.stateRoot), []);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("bootstrap requests recovery without waiting, bypasses workers and scopes key-only cleanup", async () => {
  const f = await captureFixture(), entered = gate(), release = gate();
  try {
    const seed = f.consumer(); await seed.commitTurn(f.turn()); await seed.dispose();
    const before = f.lookups.length; let loads = 0;
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding,
      async loadSdk() { loads++; entered.release(); await release.promise; return f.sdk; } });
    const engine = f.registrations.engine.factory();
    await f.registrations.service.start({ scheduler: hostScheduler().scheduler });
    assert.deepEqual(await engine.bootstrap({ sessionKey: "agent:om-worker:om-worker:owned" }), { bootstrapped: false, reason: "not_source_target" });
    assert.equal(loads, 0);
    const publicTarget = { agentId: "main", sessionId: "old", sessionKey: "agent:main:main", storePath: f.legacyStore };
    const params = { sessionId: "old", sessionKey: "agent:main:main",
      sessionTarget: { ...publicTarget, expectedLifecycleRevision: "opaque-revision", expectedWriterRunId: "opaque-writer" },
      runtimeContext: { sessionTarget: publicTarget } };
    assert.deepEqual(await engine.bootstrap(params), { bootstrapped: false, reason: "background_wake_requested" });
    await entered.promise; params.sessionTarget.sessionId = "caller-mutation";
    await assert.rejects(f.registrations.lifecycle.cleanup({ reason: "delete" }), /^Error: OM_CLEANUP_REFUSED$/);
    let joined = false;
    const closing = f.registrations.lifecycle.cleanup({ reason: "delete", sessionKey: "agent:main:main" }).then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false);
    release.release(); await closing;
    assert.equal(f.lookups.length, before, "cancelled recovery never reached native session lookup");
    await f.registrations.dispose();
  } finally { release.release(); await f.registrations.dispose?.(); await f.clean(); }
});
test("durable capture ACK does not wait for service recovery and disposal joins its issued read", async () => {
  const f = await captureFixture(), entered = gate(), release = gate();
  try {
    const binding = actualBinding(), store = binding.runtimeStore;
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk,
      loadBinding: () => ({ ...binding, runtimeStore: { ...store, async discoverScopes(r) {
        const result = await store.discoverScopes(r); entered.release(); await release.promise; return result;
      } } }) });
    const engine = f.registrations.engine.factory();
    await f.registrations.service.start({ scheduler: hostScheduler().scheduler });
    assert.deepEqual(await engine.commitTurn(f.turn()), { status: "committed" });
    await entered.promise;
    let joined = false; const closing = f.registrations.dispose().then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false);
    release.release(); await closing;
    await assert.rejects(engine.commitTurn(f.turn("after-dispose")));
  } finally { release.release(); await f.registrations.dispose?.(); await f.clean(); }
});
test("capture ACK is independent of queued callbacks and bootstrap reports only accepted notifications", async () => {
  const f = await captureFixture(), transport = hostScheduler(false), warnings: string[] = [];
  try {
    (f.api as any).logger = { warn(code: string) { warnings.push(code); } };
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding, loadSdk: async () => f.sdk });
    const engine = f.registrations.engine.factory(), turn = f.turn();
    const params = { sessionId: "old", sessionKey: turn.sessionKey,
      sessionTarget: { agentId: "main", sessionId: "old", sessionKey: turn.sessionKey, storePath: f.nativeStore } };
    assert.deepEqual(await engine.bootstrap(params), { bootstrapped: false, reason: "background_unavailable" });
    assert.deepEqual(await engine.commitTurn(turn), { status: "committed" }, "capture-only operation needs no service owner");
    assert.equal(transport.jobs.length, 0);
    await f.registrations.service.start({ scheduler: transport.scheduler });
    assert.deepEqual(await engine.commitTurn(f.turn("pending-job")), { status: "committed" });
    assert.equal(transport.jobs.length, 1); assert.equal(transport.jobs[0].started, false);
    assert.deepEqual(await engine.bootstrap(params), { bootstrapped: false, reason: "background_wake_requested" });
    transport.setRefused(true);
    assert.deepEqual(await engine.bootstrap(params), { bootstrapped: false, reason: "background_wake_requested" });
    assert.deepEqual(await engine.bootstrap({ ...params, sessionId: "unmatched", sessionTarget: { ...params.sessionTarget, sessionId: "unmatched" } }),
      { bootstrapped: false, reason: "background_unavailable" });
    assert.deepEqual(await engine.commitTurn(f.turn("refused-job")), { status: "committed" });
    assert.equal(transport.jobs.length, 1, "matching pending capture and bootstrap wakes share accepted transport; unmatched refusal does not retry");
    assert.deepEqual(await engine.commitTurn(turn), { status: "duplicate" }, "missing/refused wake never rolls capture back");
    const before = f.lookups.length;
    transport.controller.abort();
    assert.deepEqual(await engine.bootstrap(params), { bootstrapped: false, reason: "background_unavailable" });
    for (const job of transport.jobs) { assert.equal(job.canceled, true); await job.run(); }
    assert.equal(f.lookups.length, before, "expired callbacks cannot read source identity");
    assert.deepEqual(warnings, Array(4).fill("OM_SERVICE_BACKGROUND_UNAVAILABLE"));
    await f.registrations.dispose();
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("registration drives real maintenance accounting after caught-up extraction without an output loop", async () => {
  const f = await captureFixture(), transport = hostScheduler(false);
  try {
    const binding = actualBinding(), store = binding.runtimeStore;
    const seed = f.consumer(); await seed.commitTurn(f.turn()); await seed.dispose();
    const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store,
    });
    assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
    try {
      const [scope] = await attached.binding.discoverScopes(), input = await attached.binding.forScope(scope).prepareObserver(); assert.ok(input);
      assert.equal((await store.commitObserver({ databasePath: attached.binding.identity.databasePath, scope, input, batchId: "caught-up-seed", records: [] })).status, "ok");
    } finally { await attached.binding.dispose(); }
    let renders = 0, candidates = 0;
    const warnings: string[] = []; (f.api as any).logger = { warn(code: string) { warnings.push(code); } };
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding: () => ({ ...binding,
      async renderCurrentMemory(request) { renders++; return binding.renderCurrentMemory(request); },
      async prepareMaintenanceCandidate(request) { candidates++; return binding.prepareMaintenanceCandidate(request); },
    }) });
    const engine = f.registrations.engine.factory(); await f.registrations.service.start({ scheduler: transport.scheduler });
    const sessionTarget = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    assert.deepEqual(await engine.bootstrap({ ...sessionTarget, sessionTarget }), { bootstrapped: false, reason: "background_wake_requested" });
    await transport.jobs[0].run(); assert.equal(transport.jobs.length, 2);
    await transport.jobs[1].run();
    assert.equal(renders, 2, "real observation and reflection passes each read complete fresh accounting even when below pressure");
    assert.equal(candidates, 0, "empty corpus skips before any native maintenance attempt/model");
    assert.equal(transport.jobs.length, 2, "caught-up empty passes do not rearm the owner");
    assert.deepEqual(warnings, []);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});

test("registered service owns real telemetry startup, coordinator gauges, store diagnostics and idempotent closure", async () => {
  const f = await captureFixture(), transport = hostScheduler(false), c = await collector(), telemetry = createTelemetry(true);
  let sink: DiagnosticSink | undefined, starts = 0;
  try {
    const binding = actualBinding(), store = binding.runtimeStore;
    const seed = f.consumer(); await seed.commitTurn(f.turn()); await seed.dispose();
    const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store,
    });
    assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
    try {
      const [scope] = await attached.binding.discoverScopes(), input = await attached.binding.forScope(scope).prepareObserver(); assert.ok(input);
      assert.equal((await store.commitObserver({ databasePath: attached.binding.identity.databasePath, scope, input, batchId: "telemetry-caught-up", records: [] })).status, "ok");
    } finally { await attached.binding.dispose(); }
    (f.api as any).logger = { warn() { throw Error("throwing logger"); } };
    registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding(diagnostic) { sink = diagnostic; return binding; },
      createTelemetry() { return { ...telemetry, start() { starts++; return telemetry.start(c.environment); } }; } });
    assert.equal(starts, 0); assert.equal(c.received.length, 0); assert.equal(telemetry.status().state, "unconfigured");
    assert.equal(f.registrations.service.start({ scheduler: transport.scheduler }), undefined);
    await telemetry.start(c.environment); assert.equal(telemetry.status().state, "ready");
    sink!({ version: 1, layer: "native", operation: "capture", site: "capture_execution", sqliteCode: 5 });
    const engine = f.registrations.engine.factory(), sessionTarget = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
    await engine.bootstrap({ ...sessionTarget, sessionTarget }); await transport.jobs[0].run(); await transport.jobs[1].run();
    await telemetry.flush();
    assert.deepEqual(exportedSpans(c.received).map(s => s.name), ["om.observation_maintenance", "om.reflection_maintenance"]);
    const metric = c.received.filter(r => r.path === "/v1/metrics").at(-1)!;
    const instruments = (await decodeExport("metrics", metric.body)).resourceMetrics[0].scopeMetrics[0].metrics;
    for (const name of ["om.work.live", "om.work.pending"]) assert.equal(instruments.find((m: any) => m.name === name).gauge.dataPoints[0].asDouble, 0);
    assert.ok(c.received.some(r => JSON.stringify(r.body).includes("OM_STORE_DIAGNOSTIC")));
    const closed = f.registrations.service.stop(); assert.equal(f.registrations.dispose(), closed); await closed;
    assert.equal(telemetry.status().state, "stopped");
    const before = c.received.length; telemetry.begin("observer").end({ outcome: "saved", records: 1 }); await telemetry.flush(); assert.equal(c.received.length, before);
  } finally { await f.registrations.dispose?.(); await telemetry.shutdown(); await c.close(); await f.clean(); }
});

test("lazy SDK wait cannot retain caller-owned accepted payload or ACK after local cleanup", async () => {
  const f = await captureFixture();
  try {
    const entered = gate(), release = gate();
    registerCapturePlugin(f.api, { environment: target, loadBinding: actualBinding, async loadSdk() { entered.release(); await release.promise; return f.sdk; } });
    const engine = f.registrations.engine.factory(), turn = f.turn();
    const pending = engine.commitTurn(turn), rejected = assert.rejects(pending);
    await Promise.race([entered.promise, pending]);
    turn.messages[0].content = "changed";
    const cleanup = f.registrations.lifecycle.cleanup({ reason: "disable", sessionKey: turn.sessionKey });
    release.release(); await rejected; await cleanup;
    assert.deepEqual(await readdir(f.stateRoot), []);
    await f.registrations.dispose();
  } finally { await f.clean(); }
});
