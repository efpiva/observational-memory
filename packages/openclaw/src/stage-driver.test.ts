import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import type { StoreDiagnostic } from "@efpiva/observational-memory/diagnostics";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, ReflectorInput, RuntimeStore, StageCandidateRequest, WorkDispatch } from "@efpiva/observational-memory/bridge";
import { addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionAccess, SessionScopeAccess } from "./host/session-access.ts";
import type { ServiceDriveContext } from "./service.ts";
import { createStageDriver } from "./stage-driver.ts";
import type { StageDriverDiagnostic } from "./stage-driver.ts";
import type { StageWorkerRefusalDetail } from "./stage-publication.ts";
import { inputHash } from "./worker-input.ts";
import { createTelemetry } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import { collector, decodeExport, exportedSpans } from "./telemetry-test-fixture.ts";
import { createNativeStageWorkers } from "./workers.ts";
import type { NativeStageResult } from "./workers.ts";
import { clean, responsesTurn } from "./stage-worker-test-fixture.ts";

// Real API12 capture, grants, candidates, recorder, coordinator and SQLite effects.
// Only host/model transport and its prepared-input reports are synthetic local fixtures.
const native = loadNativeBinding(addonPath);
type Capture = Awaited<ReturnType<typeof captureFixture>>;
type Stage = "observer" | "reflector";
function turn(f: Capture, key = "A", messages: unknown[] = [{ role: "user", content: `source ${key}`, timestamp: 123456789 }, { role: "assistant", content: [{ type: "text", text: `answer ${key}` }], timestamp: 123456789 }]) {
  return { ...f.turn(key), messages };
}
async function fixture(options: {
  messages?: unknown[]; emptyReflection?: boolean; telemetry?: TelemetryObserver;
  diagnostic?: (code: StageDriverDiagnostic, detail?: StageWorkerRefusalDetail) => void;
  beforeModel?: (stage: Stage, f: Awaited<ReturnType<typeof fixture>>) => Promise<void>;
  store?: (store: RuntimeStore) => RuntimeStore;
  returned?: (result: NativeStageResult, stage: Stage, f: Awaited<ReturnType<typeof fixture>>) => NativeStageResult;
} = {}) {
  const f = await captureFixture();
  const store = options.store?.(native.runtimeStore) ?? native.runtimeStore;
  const consumer = f.consumer(); await consumer.commitTurn(turn(f, "A", options.messages));
  f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
  const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
    host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store, loadMemoryView: async () => native,
  });
  assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
  const binding = attached.binding, [scope] = await binding.discoverScopes();
  const access = binding.forScope(scope), made = native.createWorkCoordinator(1);
  assert.equal(made.status, "ok"); if (made.status !== "ok") assert.fail();
  const owner = made.coordinator, woken = owner.wake(scope);
  assert.equal(woken.status, "ok"); if (woken.status !== "ok") assert.fail();
  let dispatch = woken.dispatches[0];
  const requests: StageCandidateRequest[] = [], calls: Stage[] = [], prompts: string[] = [], diagnostics: StageDriverDiagnostic[] = [];
  const workers = createNativeStageWorkers({ config: f.config, signal: f.controller.signal, binding: native, environment: target,
    host: { profileApi: f.api, currentConfig: f.host.currentConfig, resolveAgentWorkspaceDir: () => "/synthetic/worker",
      resolveDefaultModelForAgent: () => ({ provider: "synthetic", model: "synthetic" }),
      async runEmbeddedAgent(p) {
        const body = JSON.parse(p.prompt), stage: Stage = body.stage; calls.push(stage); prompts.push(p.prompt);
        const tools = workers.toolFactory(p); assert.ok(tools);
        const event = { runId: p.runId, sessionId: p.sessionId, provider: "synthetic", model: "synthetic", systemPrompt: p.extraSystemPrompt, prompt: p.prompt, historyMessages: [], imagesCount: 0, tools };
        workers.inputObserver(event, { agentId: p.agentId, sessionId: p.sessionId, sessionKey: p.sessionKey });
        responsesTurn(p, workers, 1);
        await options.beforeModel?.(stage, result);
        const ids = stage === "observer" ? body.sourceMetadata.map((s: any) => s.sourceId) : body.observations.map((o: any) => o.id);
        await tools[1].execute("synthetic-record", { outcome: "complete", records: stage === "reflector" && options.emptyReflection ? []
          : [{ text: `Synthetic ${stage} evidence.`, importance: "high", proposedClassification: { state: "not_configured" }, [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: ids }] });
        responsesTurn(p, workers, 2);
        return clean(p, event, tools);
      } } });
  const details: (StageWorkerRefusalDetail | undefined)[] = [];
  const driver = createStageDriver({ binding: { ...native, runtimeStore: store }, diagnostic: (code, detail) => {
    diagnostics.push(code); details.push(detail); options.diagnostic?.(code, detail);
  }, telemetry: options.telemetry, workers: {
    async runStage(request, policy, opts) {
      requests.push(request);
      const output = await workers.runStage(request, policy, opts);
      return options.returned?.(output, request.stage, result) ?? output;
    },
  } });
  const result = { f, store, consumer, binding, access, scope, owner, workers, driver, requests, calls, prompts, diagnostics, details,
    context(override: Partial<SessionScopeAccess> = {}): ServiceDriveContext {
      return { dispatch, access: { ...access, ...override }, binding, signal: binding.signal, check() { assert.equal(binding.signal.aborted, false); }, refresh() {
        const r = owner.refresh(dispatch.attempt); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.dispatch;
      } };
    },
    finish(outcome: "yield" | "failed" | "caught_up"): readonly WorkDispatch[] {
      const done = owner.finish(dispatch.attempt, outcome); assert.equal(done.status, "ok"); if (done.status !== "ok") assert.fail();
      if (done.dispatches.length) dispatch = done.dispatches[0]; return done.dispatches;
    },
    wake() {
      const wake = owner.wake(scope); assert.equal(wake.status, "ok"); if (wake.status !== "ok") assert.fail();
      if (wake.dispatches.length) dispatch = wake.dispatches[0]; return wake.dispatches;
    },
    async memory(start = "0"): Promise<readonly MemoryRecord[]> {
      const read = await native.runtimeStore.readWindowMemory({ databasePath: binding.identity.databasePath, scope, processingStart: start, maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 });
      assert.equal(read.status, "ok"); if (read.status !== "ok") assert.fail(); return read.result.records.map(o => o.record);
    },
    async progress(stage: Stage, start = "0") {
      const p = await native.runtimeStore.readStageProgress({ databasePath: binding.identity.databasePath, scope, stage, processingStart: start });
      assert.equal(p.status, "ok"); if (p.status !== "ok") assert.fail(); return p.result;
    },
    async close() { owner.close(); await workers.dispose(); await binding.dispose(); await consumer.dispose(); await f.clean(); },
  };
  return result;
}

test("accepted turn -> real workers -> independent saves -> reopened provenance and exact orientation manifests", async () => {
  const messages = [
    { role: "user", content: "source A", timestamp: 123456789, idempotencyKey: "native-user-key", __openclaw: {
      senderIsOwner: false, senderId: "gateway-owner", senderName: "Synthetic User", senderIdentity: { type: "profile", id: "gateway-owner" },
      requesterOrigin: { sessionKey: "agent:main:synthetic", operatorProfileId: "gateway-owner" }, modelPromptProjection: { version: 1, text: "source A" },
    } },
    { role: "assistant", content: [{ type: "text", text: "answer A" }], timestamp: 123456789, __openclaw: { runId: "native-run" } },
  ];
  const h = await fixture({ messages });
  try {
    const input = await h.access.prepareObserver(); assert.ok(input);
    assert.deepEqual(input.messages.map(m => JSON.parse(m.rawJson)), messages);
    assert.equal((await h.progress("observer")).revision, "0"); assert.equal((await h.progress("reflector")).revision, "0");
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(h.diagnostics, []);
    const observerRequest = h.requests[0]; assert.equal(observerRequest.stage, "observer");
    if (observerRequest.stage !== "observer") assert.fail();
    assert.deepEqual(observerRequest.sources.map(s => s.fields.capturedJson), input.messages.map(m => m.rawJson));
    assert.ok(observerRequest.sources[0].fields.valuePaths.some(p => JSON.stringify(p) === '["__openclaw","senderIdentity","id"]'));
    const records = await h.memory(); assert.equal(records.length, 2);
    const [observation, reflection] = records;
    assert.match(observation.id, /^[a-f0-9-]{36}$/); assert.notEqual(observation.id, reflection.id);
    assert.deepEqual(observation.derivation, { kind: "observation", sources: input.messages.map(m => m.binding.source) });
    assert.deepEqual(reflection.derivation, { kind: "reflection", observationIds: [observation.id] });
    assert.deepEqual(observation.metadata.sourceTime, { kind: "unix_millis", value: "123456789" });
    assert.deepEqual(reflection.metadata.sourceTime, observation.metadata.sourceTime);
    for (const r of records) {
      assert.deepEqual(r.metadata.eventTime, { kind: "unknown" }); assert.deepEqual(r.metadata.admittedClassification, { kind: "not_configured" });
      assert.deepEqual(r.metadata.proposedClassification, { kind: "not_configured" }); assert.equal(r.metadata.explanation, null); assert.ok(r.metadata.policyRevision);
    }
    assert.equal(h.requests[1].orientation.length, 0); // Newly saved observation is citable, not duplicated.
    const o = await h.progress("observer"), r = await h.progress("reflector");
    assert.deepEqual(o.cursor, { stage: "observer", capturedRevision: input.capturedRevision });
    assert.equal(r.revision, "1"); assert.equal(o.revision, "1");
    assert.deepEqual(await h.access.readCheckpoint(), { start: "0", current: input.capturedRevision });
    h.finish("yield"); assert.equal(await h.driver(h.context()), "caught_up"); h.finish("caught_up");
    await h.binding.dispose();
    const reopened = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: h.f.host, config: h.f.config, environment: target, loadSdk: async () => h.f.sdk, loadStore: async () => native.runtimeStore, loadMemoryView: async () => native,
    });
    assert.equal(reopened.status, "attached"); if (reopened.status !== "attached") assert.fail();
    const [s] = await reopened.binding.discoverScopes(), scoped = reopened.binding.forScope(s);
    assert.equal(await scoped.prepareObserver(), null); assert.equal(await scoped.prepareReflector(), null);
    assert.deepEqual((await scoped.readOrientation("0")).map(o => o.id), records.map(r => r.id)); await reopened.binding.dispose();
  } finally { await h.close(); }
});

test("extraction progresses with bounded orientation from 66 active records", async () => {
  const h = await fixture();
  try {
    const scoped = { databasePath: h.binding.identity.databasePath, scope: h.scope }, input = await h.access.prepareObserver(); assert.ok(input);
    const records: MemoryRecord[] = Array.from({ length: 64 }, (_, i) => ({ id: `seed-${i}`, text: `Whole observation ${i}`, metadata: {
      sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
      proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "fixture", explanation: null,
    }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }));
    assert.equal((await h.store.commitObserver({ ...scoped, input, batchId: "seed-observer", records })).status, "ok");
    const reflected = await h.access.prepareReflector(); assert.ok(reflected);
    assert.equal((await h.store.commitReflector({ ...scoped, input: reflected, batchId: "seed-reflector", records: records.slice(0, 2).map((r, i) => ({
      ...r, id: `reflection-${i}`, derivation: { kind: "reflection", observationIds: [r.id] },
    })) })).status, "ok");
    const orientation = await h.access.readOrientation("0"); assert.equal(orientation.length, 64);
    await h.consumer.commitTurn(turn(h.f, "B")); h.wake();
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(h.requests[0].orientation, orientation);
    assert.deepEqual(h.diagnostics, []); assert.equal(await h.access.prepareObserver(), null);
  } finally { await h.close(); }
});

test("four-message recovery turn preserves internal continuation through independent stage checkpoints", async () => {
  const messages = [
    { role: "user", content: "recover the requested result", timestamp: 123456789 },
    { role: "assistant", content: [], stopReason: "error", errorMessage: "context overflow", errorCode: "context_length_exceeded", timestamp: 123456789 },
    { role: "user", content: "Continue after compaction and finish the request.", provenance: { kind: "internal_system" }, display: false, timestamp: 123456789 },
    { role: "assistant", content: [{ type: "text", text: "recovered successfully" }], stopReason: "stop", timestamp: 123456789 },
  ];
  const h = await fixture({ messages });
  try {
    const input = await h.access.prepareObserver(); assert.ok(input);
    assert.equal(input.messages.length, 4);
    assert.deepEqual(input.messages.map(m => JSON.parse(m.rawJson)), messages);
    assert.equal((await h.progress("observer")).revision, "0");
    assert.equal((await h.progress("reflector")).revision, "0");
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(h.diagnostics, []);
    const request = h.requests[0]; assert.equal(request.stage, "observer"); if (request.stage !== "observer") assert.fail();
    assert.equal(request.sources.length, 4);
    assert.deepEqual(request.sources.map(s => s.fields.capturedJson), input.messages.map(m => m.rawJson));
    for (const path of [["display"], ["provenance", "kind"]]) {
      assert.ok(request.sources[2].fields.valuePaths.some(p => JSON.stringify(p) === JSON.stringify(path)));
    }
    assert.deepEqual(request.sources[2].fields.excludedPaths, []);
    assert.deepEqual(request.sources.map(s => s.classification), messages.map(() => ({ kind: "not_configured" })));
    // Inspect the actual worker prompt after real candidate extraction, not a
    // second preparation. Only host/model transport remains synthetic.
    const sourceFields = JSON.parse(h.prompts[0]).sourceFields.sources;
    const value = (i: number, path: (string | number)[]) => sourceFields[i].fields.find((f: { path: (string | number)[] }) => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;
    assert.equal(sourceFields.length, 4);
    assert.equal(value(1, ["errorMessage"]), '"context overflow"');
    assert.equal(value(1, ["stopReason"]), '"error"');
    assert.equal(value(2, ["display"]), "false");
    assert.equal(value(2, ["provenance", "kind"]), '"internal_system"');
    assert.equal(value(2, ["content"]), JSON.stringify(messages[2].content));
    assert.equal(value(3, ["content", 0, "text"]), '"recovered successfully"');
    const records = await h.memory(); assert.equal(records.length, 2);
    assert.deepEqual(records[0].derivation, { kind: "observation", sources: input.messages.map(m => m.binding.source) });
    assert.deepEqual(records[1].derivation, { kind: "reflection", observationIds: [records[0].id] });
    for (const record of records) assert.deepEqual(record.metadata.admittedClassification, { kind: "not_configured" });
    const observer = await h.progress("observer"), reflector = await h.progress("reflector");
    assert.equal(observer.revision, "1"); assert.equal(reflector.revision, "1");
    assert.deepEqual(observer.cursor, { stage: "observer", capturedRevision: input.capturedRevision });
    assert.ok(observer.lastResult); assert.ok(reflector.lastResult);
    assert.deepEqual(reflector.cursor, { stage: "reflector", after: { revision: observer.lastResult.scopeRevision, ordinal: "0" } });
    assert.ok(BigInt(reflector.lastResult.scopeRevision) > BigInt(observer.lastResult.scopeRevision));
    assert.deepEqual(await h.access.readCheckpoint(), { start: "0", current: input.capturedRevision });
    assert.equal(await h.access.prepareObserver(), null); assert.equal(await h.access.prepareReflector(), null);
    h.finish("yield"); assert.equal(await h.driver(h.context()), "caught_up"); h.finish("caught_up");
  } finally { await h.close(); }
});

test("complete orientation remains in candidate and grant, with only citable-role representation duplicates removed", async () => {
  const h = await fixture();
  try {
    assert.equal(await h.driver(h.context()), "yield"); const first = await h.memory(); h.finish("yield");
    await h.consumer.commitTurn(turn(h.f, "B")); h.wake();
    let prepared: ReflectorInput | null = null;
    assert.equal(await h.driver(h.context({ async prepareReflector() { prepared = await h.access.prepareReflector(); return prepared; } })), "yield");
    const [observer, reflector] = h.requests.slice(2);
    assert.deepEqual(observer.orientation.map(v => v.id), first.map(v => v.id));
    assert.deepEqual(reflector.orientation.map(v => v.id), first.map(v => v.id));
    assert.equal(reflector.stage, "reflector"); if (reflector.stage !== "reflector") assert.fail();
    assert.equal(reflector.observations.length, 1);
    assert.ok(prepared);
    // Citable and orientation records have different digest domains. Preserve the prepared page's digest.
    const supplied = (prepared as ReflectorInput).observations[0];
    assert.equal(reflector.observations[0].contentDigest, supplied.contentDigest);
    assert.deepEqual(reflector.observations[0].sourceTime, supplied.record.metadata.sourceTime);
    assert.deepEqual(reflector.observations[0].classification, supplied.record.metadata.admittedClassification);
    assert.equal(new Set([...reflector.observations, ...reflector.orientation].map(v => v.id)).size, 3);
    assert.deepEqual(h.diagnostics, []);
  } finally { await h.close(); }
});

test("clean-empty reflection saves examination cursor without creating a reflection", async () => {
  const h = await fixture({ emptyReflection: true });
  try {
    assert.equal(await h.driver(h.context()), "yield"); assert.equal((await h.memory()).length, 1);
    const observer = await h.progress("observer"), reflector = await h.progress("reflector");
    assert.equal(observer.revision, "1"); assert.equal(reflector.revision, "1"); assert.deepEqual(reflector.lastResult?.recordIds, []);
    assert.equal(await h.access.prepareReflector(), null);
  } finally { await h.close(); }
});

test("later-stage failure preserves Observer; unchanged failure does not self-rearm, external wake resumes", async () => {
  let reject = true;
  const h = await fixture({ returned: (r, stage) => stage === "reflector" && reject ? { status: "error", code: "UNCLEAN_TERMINAL" } : r });
  try {
    assert.equal(await h.driver(h.context()), "failed"); assert.equal((await h.memory()).length, 1);
    assert.equal((await h.progress("observer")).revision, "1"); assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(h.diagnostics, ["OM_STAGE_WORKER_REFUSED"]);
    assert.equal(h.details[0]?.stage, "reflector"); assert.equal(h.details[0]?.workerCode, "UNCLEAN_TERMINAL"); assert.equal(h.details[0]?.branch, "error_result");
    assert.deepEqual(h.finish("failed"), []); reject = false; assert.equal(h.wake().length, 1);
    assert.equal(await h.driver(h.context()), "yield"); assert.deepEqual(h.calls, ["observer", "reflector", "reflector"]);
    assert.equal((await h.memory()).length, 2);
  } finally { await h.close(); }
});

test("exclusive checkpoint refusal preserves saved A and pending B until one explicit recovery wake", async () => {
  const events: StoreDiagnostic[] = [];
  const h = await fixture({ store: () => loadNativeBinding(addonPath, event => events.push(event)).runtimeStore });
  const scoped = { databasePath: h.binding.identity.databasePath, scope: h.scope };
  const window = { ...scoped, processingStart: "0" };
  // Read only addon-owned state, also used verbatim by the fresh-process readback.
  const reads = [
    ["read", { ...scoped, advancementId: "A" }], ["read", { ...scoped, advancementId: "B" }],
    ["readWindowMemory", { ...window, maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 }],
    ["readCheckpoint", scoped],
    ["readStageProgress", { ...window, stage: "observer" }], ["readStageProgress", { ...window, stage: "reflector" }],
    ["prepareObserver", { ...window, maxBytes: 8388608 }], ["prepareReflector", { ...window, limit: 64, maxBytes: 2097152 }],
  ] as const;
  // Keep the command list local to this regression, not a fixture abstraction.
  const snapshot = () => Promise.all(reads.map(async ([operation, request]) => {
    const reply = await (h.store[operation] as (request: unknown) => Promise<unknown>)(request);
    assert.equal((reply as { status: string }).status, "ok"); return reply;
  }));
  try {
    const inputA = await h.access.prepareObserver(); assert.ok(inputA);
    assert.equal(await h.driver(h.context()), "yield"); assert.equal(h.finish("yield").length, 1);
    assert.equal(await h.driver(h.context()), "caught_up"); assert.deepEqual(h.finish("caught_up"), []);
    const recordsA = await h.memory(), observerA = await h.progress("observer"), reflectorA = await h.progress("reflector");
    const checkpointA = await h.access.readCheckpoint();
    assert.equal(recordsA.length, 2); assert.equal(observerA.revision, "1"); assert.equal(reflectorA.revision, "1");
    assert.deepEqual(checkpointA, { start: "0", current: inputA.capturedRevision });
    assert.equal(await h.access.prepareObserver(), null); assert.equal(await h.access.prepareReflector(), null);
    const captureA = await h.store.read({ ...scoped, advancementId: "A" });
    assert.equal(captureA.status, "ok"); if (captureA.status !== "ok") assert.fail();
    assert.equal(captureA.result.target?.messagesJson, JSON.stringify(turn(h.f, "A").messages));
    await h.consumer.commitTurn(turn(h.f, "B"));
    const captureB = await h.store.read({ ...scoped, advancementId: "B" });
    assert.equal(captureB.status, "ok"); if (captureB.status !== "ok") assert.fail();
    assert.ok(captureB.result.target);
    assert.equal(captureB.result.target.messagesJson, JSON.stringify(turn(h.f, "B").messages));
    const pendingB = await h.access.prepareObserver(); assert.ok(pendingB);
    assert.equal(pendingB.target.advancementId, "B");
    const before = await snapshot();
    assert.equal(h.wake().length, 1); assert.deepEqual(h.calls, ["observer", "reflector"]);
    assert.deepEqual(events, []); assert.deepEqual(h.diagnostics, []);

    const fixturePath = fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture", import.meta.url));
    const child = spawn(fixturePath, ["lock", scoped.databasePath], { stdio: ["pipe", "pipe", "pipe"], timeout: 15000, killSignal: "SIGKILL" });
    const closed = new Promise<void>((resolve, reject) => {
      child.once("error", reject);
      child.once("close", (code, signal) => code === 0 && signal === null ? resolve() : reject(new Error("exclusive writer fixture failed")));
    });
    void closed.catch(() => {}); // The finally block always joins, including readiness failures.
    const lines = createInterface({ input: child.stdout });
    let released = false;
    lines.on("line", line => { if (line === "RELEASED") released = true; });
    try {
      await new Promise<void>((resolve, reject) => {
        const finish = (error?: Error) => {
          clearTimeout(timer); lines.off("line", ready); child.off("error", failed); child.off("close", earlyClose);
          if (error) reject(error); else resolve();
        };
        const ready = (line: string) => { if (line === "LOCKED") finish(); };
        const failed = (error: Error) => finish(error);
        const earlyClose = () => finish(new Error("exclusive writer closed before readiness"));
        const timer = setTimeout(() => finish(new Error("exclusive writer readiness timed out")), 5000);
        lines.on("line", ready); child.once("error", failed); child.once("close", earlyClose);
      });
      assert.equal(await h.driver(h.context()), "failed");
      assert.deepEqual(h.calls, ["observer", "reflector"]); assert.equal(h.requests.length, 2);
      assert.deepEqual(events, [
        { version: 1, layer: "native", operation: "read_checkpoint", site: "reader_acquisition", sqliteCode: 5 },
        { version: 1, layer: "typescript", operation: "read_checkpoint", site: "reply_refused", code: "STORAGE_FAILURE" },
      ]);
      assert.deepEqual(h.diagnostics, ["OM_STAGE_DRIVER_FAILED"]);
      assert.deepEqual(h.finish("failed"), [], "failed attempt does not dispatch its own successor");
    } finally {
      if (!child.stdin.destroyed) child.stdin.end("release\n");
      try { await closed; } finally { lines.close(); }
    }
    assert.equal(released, true);
    assert.deepEqual(await snapshot(), before, "refusal and fixture release do not mutate saved or pending state");
    assert.deepEqual(await h.memory(), recordsA);
    assert.deepEqual(await h.progress("observer"), observerA); assert.deepEqual(await h.progress("reflector"), reflectorA);
    assert.deepEqual(await h.access.readCheckpoint(), checkpointA);
    assert.deepEqual(await h.access.prepareObserver(), pendingB);
    assert.deepEqual(h.calls, ["observer", "reflector"], "release/readback does not run inference");
    assert.equal(h.wake().length, 1, "one explicit later wake owns the recovery attempt");
    assert.equal(await h.driver(h.context()), "yield"); assert.equal(h.finish("yield").length, 1);
    assert.equal(await h.driver(h.context()), "caught_up"); assert.deepEqual(h.finish("caught_up"), []);
    assert.deepEqual(h.calls, ["observer", "reflector", "observer", "reflector"]);
    const records = await h.memory(); assert.equal(records.length, 4); assert.deepEqual(records.slice(0, 2), recordsA);
    assert.deepEqual(records[2].derivation, { kind: "observation", sources: pendingB.messages.map(m => m.binding.source) });
    assert.deepEqual(records[3].derivation, { kind: "reflection", observationIds: [records[2].id] });
    assert.equal(records[2].text, "Synthetic observer evidence."); assert.equal(records[3].text, "Synthetic reflector evidence.");
    const observerB = await h.progress("observer"), reflectorB = await h.progress("reflector");
    assert.equal(observerB.revision, "2"); assert.equal(reflectorB.revision, "2");
    assert.deepEqual(observerB.cursor, { stage: "observer", capturedRevision: pendingB.capturedRevision });
    assert.ok(observerB.lastResult); assert.ok(reflectorB.lastResult);
    assert.deepEqual(reflectorB.cursor, { stage: "reflector", after: { revision: observerB.lastResult.scopeRevision, ordinal: "0" } });
    assert.ok(BigInt(reflectorB.lastResult.scopeRevision) > BigInt(observerB.lastResult.scopeRevision));
    assert.deepEqual(observerB.lastResult.recordIds, [records[2].id]); assert.deepEqual(reflectorB.lastResult.recordIds, [records[3].id]);
    assert.deepEqual(await h.access.readCheckpoint(), { start: "0", current: pendingB.capturedRevision });
    assert.equal(await h.access.prepareObserver(), null); assert.equal(await h.access.prepareReflector(), null);
    for (const [advancementId, captured] of [["A", captureA], ["B", captureB]] as const) {
      const read = await h.store.read({ ...scoped, advancementId });
      assert.equal(read.status, "ok"); if (read.status !== "ok") assert.fail();
      // The reply's current scope revision advances; the persisted capture must not.
      assert.deepEqual(read.result.target, captured.result.target);
    }
    assert.deepEqual(h.diagnostics, ["OM_STAGE_DRIVER_FAILED"]); assert.equal(events.length, 2);
    const persisted = await snapshot();
    const probe = spawnSync(process.execPath, ["--input-type=module", "-e", `
      import assert from 'node:assert/strict';
      import { loadNativeBinding } from ${JSON.stringify(import.meta.resolve("@efpiva/observational-memory/bridge"))};
      const store = loadNativeBinding(${JSON.stringify(addonPath)}).runtimeStore;
      const results = await Promise.all(${JSON.stringify(reads)}.map(async ([operation, request]) => {
        const reply = await store[operation](request); assert.equal(reply.status, 'ok'); return reply;
      }));
      assert.deepEqual(results, ${JSON.stringify(persisted)});
      process.stdout.write(JSON.stringify(results));
    `], { encoding: "utf8", timeout: 15000, maxBuffer: 2 * 1024 * 1024 });
    assert.ifError(probe.error); assert.equal(probe.status, 0, probe.stderr);
    assert.deepEqual(JSON.parse(probe.stdout), persisted, "fresh addon process returns exact captures, records, checkpoints and empty pending preparations");
    // These are plugin capture positions, not proof of native raw-history coverage.
  } finally { await h.close(); }
});

test("missing/mismatched receipt, wrong draft stage/scope and real policy denial never publish", async () => {
  for (const kind of ["missing", "manifest", "stage", "scope", "policy"] as const) {
    const h = await fixture({ returned: (r, _stage, h) => {
      assert.equal(r.status, "finished"); if (r.status !== "finished") return r;
      if (kind === "policy") { h.f.cfg.plugins.entries["observational-memory"].config.enabled = false; return r; }
      if (kind === "missing") return { ...r, preparedInput: undefined } as unknown as NativeStageResult;
      if (kind === "manifest") return { ...r, preparedInput: { ...r.preparedInput, manifestHash: "0".repeat(64) } };
      assert.equal(r.result.status, "draft"); if (r.result.status !== "draft") return r;
      return { ...r, result: { ...r.result, ...(kind === "stage" ? { stage: "reflector" as const } : { scope: { ...r.result.scope, pluginScopeEpoch: "foreign" } }) } };
    } });
    try {
      assert.equal(await h.driver(h.context()), "failed", kind); assert.equal((await h.memory()).length, 0);
      assert.equal((await h.progress("observer")).revision, "0"); assert.equal(h.calls.length, 1);
      assert.ok(h.diagnostics.every(c => c.startsWith("OM_STAGE_")));
    } finally { await h.close(); }
  }
});

test("unsupported and oversized complete captures or orientation overflow refuse without progress", async () => {
  for (const kind of ["unsupported", "count", "bytes", "orientation"] as const) {
    const messages = kind === "unsupported" ? [{ role: "user", content: "keep all or refuse", opaque: true }]
      : kind === "count" ? Array.from({ length: 17 }, () => ({ role: "user", content: "not a fragment" }))
      : kind === "bytes" ? [{ role: "user", content: "x".repeat(2 * 1024 * 1024) }] : undefined;
    const h = await fixture({ messages, store: s => kind === "orientation" ? { ...s, async readActiveMemorySnapshot() { return { wireVersion: 3, status: "error", code: "TOO_LARGE" }; } } : s });
    try {
      assert.equal(await h.driver(h.context()), "failed", kind); assert.equal(h.calls.length, 0); assert.equal((await h.memory()).length, 0);
      assert.equal((await h.progress("observer")).revision, "0"); assert.ok(await h.access.prepareObserver());
    } finally { await h.close(); }
  }
});

test("B captured and woken while A runs stays pending after the finite A pass", async () => {
  let arrived = false;
  const h = await fixture({ beforeModel: async (stage, h) => {
    if (stage === "observer" && !arrived) { arrived = true; await h.consumer.commitTurn(turn(h.f, "B")); h.wake(); }
  } });
  try {
    assert.equal(await h.driver(h.context()), "yield"); assert.equal(h.finish("yield").length, 1);
    const pending = await h.access.prepareObserver(); assert.ok(pending); assert.equal(pending.target.advancementId, "B");
    assert.equal(await h.driver(h.context()), "yield"); assert.equal((await h.memory()).length, 4);
    assert.deepEqual(h.calls, ["observer", "reflector", "observer", "reflector"]);
  } finally { await h.close(); }
});

test("wake consumed between two empty preparations still yields, then no-progress terminates", async () => {
  const h = await fixture();
  try {
    assert.equal(await h.driver(h.context()), "yield"); h.finish("yield");
    const context = h.context({ async prepareReflector() { await h.consumer.commitTurn(turn(h.f, "B")); h.wake(); return h.access.prepareReflector(); } });
    assert.equal(await h.driver(context), "yield"); assert.equal(h.finish("yield").length, 1);
    assert.equal((await h.access.prepareObserver())?.target.advancementId, "B");
    assert.equal(await h.driver(h.context()), "yield"); h.finish("yield");
    assert.equal(await h.driver(h.context()), "caught_up"); assert.deepEqual(h.finish("caught_up"), []);
  } finally { await h.close(); }
});

test("reset during inference archives old-window results without moving the new checkpoint", async () => {
  let reset = false;
  const h = await fixture({ beforeModel: async (stage, h) => {
    if (stage === "observer" && !reset) {
      reset = true; const r = await h.store.resetLocator({ databasePath: h.binding.identity.databasePath, locator: h.binding.locator }); assert.equal(r.status, "ok");
    }
  } });
  try {
    assert.equal(await h.driver(h.context()), "yield"); assert.deepEqual(h.calls, ["observer"]);
    const checkpoint = await h.access.readCheckpoint(); assert.equal(checkpoint.start, checkpoint.current); assert.notEqual(checkpoint.start, "0");
    assert.equal((await h.memory()).length, 1); assert.equal((await h.memory(checkpoint.start)).length, 0);
    assert.equal((await h.progress("observer")).revision, "1"); assert.equal((await h.progress("observer", checkpoint.start)).revision, "0");
  } finally { await h.close(); }
});

for (const aborted of [true, false]) test(`empty native preparation rejection ${aborted ? "after close is cancelled" : "without cancellation remains driver failure"}`, async () => {
  const prepared = gate(), release = gate(); let laterPass = false, commits = 0;
  const h = await fixture({ store: store => ({ ...store,
    async prepareObserver(request) {
      const reply = await store.prepareObserver(request);
      if (laterPass) {
        assert.equal(reply.status, "ok"); if (reply.status !== "ok") assert.fail();
        assert.equal(reply.result, null); prepared.release(); await release.promise;
        if (!aborted) throw new Error("Synthetic non-aborted preparation rejection");
      }
      return reply;
    },
    async commitObserver(request) { commits++; return store.commitObserver(request); },
    async commitReflector(request) { commits++; return store.commitReflector(request); },
  }) });
  const saved = async () => ({ observer: await h.progress("observer"), reflector: await h.progress("reflector"),
    memory: await h.memory(), checkpoint: await h.store.readCheckpoint({ databasePath: h.binding.identity.databasePath, scope: h.scope }) });
  try {
    assert.equal(await h.driver(h.context()), "yield"); h.finish("yield");
    assert.equal(commits, 2); assert.deepEqual(h.calls, ["observer", "reflector"]);
    assert.deepEqual(h.diagnostics, []); const before = await saved(); laterPass = true;
    const running = h.driver(h.context());
    await Promise.race([prepared.promise, running.then(outcome => assert.fail(`Driver ended before empty read: ${outcome}`))]);
    if (aborted) h.binding.close();
    release.release(); assert.equal(await running, "failed");
    assert.deepEqual(h.diagnostics, [aborted ? "OM_STAGE_CANCELLED" : "OM_STAGE_DRIVER_FAILED"]);
    assert.deepEqual(await saved(), before); assert.equal(commits, 2);
    assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(h.finish("failed"), []);
  } finally { release.release(); await h.close(); }
});

test("cancellation after native write issuance joins the command, reports unconfirmed and never retries", async () => {
  const issued = gate(), release = gate(); let commits = 0;
  const c = await collector(), telemetry = createTelemetry(true); await telemetry.start(c.environment);
  const h = await fixture({ telemetry, store: store => ({ ...store, async commitObserver(r) {
    commits++; const result = store.commitObserver(r); issued.release(); await release.promise; return result;
  } }) });
  try {
    let settled = false;
    const running = h.driver(h.context()).then(outcome => { settled = true; return outcome; });
    await Promise.race([issued.promise, running.then(outcome => assert.fail(`Driver ended before write issuance: ${outcome}, ${h.diagnostics.join(",")}`))]);
    const disposing = h.binding.dispose(); await Promise.resolve(); assert.equal(settled, false);
    release.release(); assert.equal(await running, "failed"); await disposing;
    assert.equal(commits, 1); assert.equal((await h.memory()).length, 1);
    assert.equal((await h.progress("observer")).revision, "1"); assert.deepEqual(h.diagnostics, ["OM_STAGE_COMMIT_UNCONFIRMED"]);
    await telemetry.flush();
    const [span] = exportedSpans(c.received);
    assert.equal(span.attributes.find((a: any) => a.key === "outcome").value.stringValue, "unconfirmed");
    assert.ok(!c.received.some(r => JSON.stringify(r.body).includes("om.records.persisted")), "unknown effect is never reported as zero persisted");
  } finally { release.release(); await h.close(); await telemetry.shutdown(); await c.close(); }
});

test("unequal or unknown cited timestamps remain unknown rather than using execution time", async () => {
  for (const second of [undefined, 987654321]) {
    const h = await fixture({ messages: [{ role: "user", content: "one", timestamp: 123456789 }, { role: "assistant", content: [{ type: "text", text: "two" }], ...(second === undefined ? {} : { timestamp: second }) }] });
    try {
      assert.equal(await h.driver(h.context()), "yield");
      for (const record of await h.memory()) { assert.deepEqual(record.metadata.sourceTime, { kind: "unknown" }); assert.deepEqual(record.metadata.eventTime, { kind: "unknown" }); }
    } finally { await h.close(); }
  }
});

for (const unavailable of [false, true]) test(`actual addon stage publications retain independent Observer progress with ${unavailable ? "unavailable" : "receiving"} collector`, { timeout: 10000 }, async () => {
  const c = await collector((_q, r) => { if (unavailable) r.statusCode = 503; r.end("{}"); }), telemetry = createTelemetry(true);
  await telemetry.start(c.environment);
  const h = await fixture({ telemetry, returned: (r, stage) => stage === "reflector" ? { status: "error", code: "UNCLEAN_TERMINAL" } : r });
  try {
    const input = await h.access.prepareObserver(); assert.ok(input);
    assert.equal(await h.driver(h.context()), "failed");
    const stored = await h.memory(); assert.equal(stored.length, 1);
    assert.equal(stored[0].derivation.kind, "observation");
    assert.equal((await h.progress("observer")).revision, "1"); assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(await h.access.readCheckpoint(), { start: "0", current: input.capturedRevision });
    const captured = await native.runtimeStore.read({ databasePath: h.binding.identity.databasePath, scope: h.scope, advancementId: "A" });
    assert.equal(captured.status, "ok"); if (captured.status !== "ok") assert.fail();
    assert.equal(captured.result.target?.messagesJson, JSON.stringify(turn(h.f).messages));
    await telemetry.flush();
    const spans = exportedSpans(c.received), outcomes = Object.fromEntries(spans.map(s => [s.name, s.attributes.find((a: any) => a.key === "outcome").value.stringValue]));
    assert.deepEqual(outcomes, { "om.observer": "saved", "om.reflector": "refused" });
    for (const request of c.received) await decodeExport(request.path.endsWith("traces") ? "traces" : request.path.endsWith("logs") ? "logs" : "metrics", request.body);
    assert.equal(telemetry.status().exports.traces.last, unavailable ? "unavailable" : "full");
    assert.deepEqual(await h.memory(), stored); assert.deepEqual(h.finish("failed"), [], "telemetry cannot rearm failed stage work");
    assert.deepEqual(h.diagnostics, ["OM_STAGE_WORKER_REFUSED"]);
  } finally { await h.close(); await telemetry.shutdown(); await c.close(); }
});

test("addon-backed clean-empty stage progress is emitted without invented persisted records", async () => {
  const c = await collector(), telemetry = createTelemetry(true); await telemetry.start(c.environment);
  const h = await fixture({ telemetry, emptyReflection: true });
  try {
    assert.equal(await h.driver(h.context()), "yield"); await telemetry.flush();
    const spans = exportedSpans(c.received);
    assert.deepEqual(spans.map(s => [s.name, s.attributes.find((a: any) => a.key === "outcome").value.stringValue]), [["om.observer", "saved"], ["om.reflector", "clean_empty"]]);
    assert.deepEqual((await h.progress("reflector")).lastResult?.recordIds, []); assert.equal((await h.memory()).length, 1);
  } finally { await h.close(); await telemetry.shutdown(); await c.close(); }
});

test("throwing telemetry observer cannot change actual addon stage results or checkpoints", async () => {
  const h = await fixture({ telemetry: { begin() { throw Error("private sink failure"); }, work() { throw Error(); }, store() { throw Error(); } } });
  try {
    assert.equal(await h.driver(h.context()), "yield"); assert.equal((await h.memory()).length, 2);
    assert.equal((await h.progress("observer")).revision, "1"); assert.equal((await h.progress("reflector")).revision, "1");
    assert.deepEqual(h.diagnostics, []);
  } finally { await h.close(); }
});
