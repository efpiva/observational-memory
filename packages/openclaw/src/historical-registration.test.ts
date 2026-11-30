import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import type { HistoricalDescriptor, HistoricalInputEntry } from "@efpiva/observational-memory/runtime-store";
import { registerCapturePlugin } from "./index.ts";
import { createHistoricalStageDriver } from "./historical-stage-driver.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { captureFixture, target } from "./host/capture-test-fixture.ts";
import { native, ok } from "./historical-driver-test-fixture.ts";
import { hostScheduler } from "./service-test-scheduler.ts";
import { clean, responsesTurn } from "./stage-worker-test-fixture.ts";
import { createTelemetry } from "./telemetry.ts";
import type { Completion, Operation } from "./telemetry.ts";
import type { NativeStageParams } from "./workers.ts";

const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
const scopeKeys = ["hostNamespace", "persistenceDomain", "agentId", "nativeStoreId", "sessionKey", "sessionId", "lineageId", "nativeGeneration", "pluginScopeEpoch"] as const;
const targetKeys = scopeKeys.slice(0, 6);

test("internal registration drive uses the existing service/workers for sealed history, exact refusal, default delegation and reopen", async () => {
  const f = await captureFixture(), warnings: string[] = [], calls: string[] = [], outcomes: [Operation, Completion][] = [];
  let factoryCalls = 0, coordinators = 0, defaults = 0, renders = 0, candidates = 0, registering = false;
  let mismatch: "nativeGeneration" | "pluginScopeEpoch" | undefined;
  const store = native.runtimeStore;
  try {
    assert.equal(native.getBindingInfo().apiVersion, 36); assert.equal(native.getBindingInfo().storeSchemaVersion, 23);
    const seed = f.consumer(); await seed.commitTurn(f.turn()); await seed.dispose();
    f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
    f.api.logger = { warn(code: string) { warnings.push(code); } };
    const attach = (sessionId = "old") => createSessionAccess({ ...activation, sessionId }, {
      host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store,
    });
    const attached = await attach(); assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
    const [scope] = await attached.binding.discoverScopes(), databasePath = attached.binding.identity.databasePath;
    const entries: HistoricalInputEntry[] = ["user", "assistant"].map((role, i) => ({
      rawJson: JSON.stringify({ type: "message", id: `synthetic-${i}`, parentId: null,
        message: { role, content: role === "user" ? `Synthetic registration history ${i}.` : [{ type: "text", text: `Synthetic registration history ${i}.` }] } }),
      native: { entryId: `synthetic-${i}`, parentEntryId: null, timestamp: { kind: "unix_millis", value: "123456789" } },
    }));
    const descriptor: HistoricalDescriptor = { scope, importId: "registration-history", sourceFormat: "openclaw-2026.11.5/session-v3",
      snapshotDigest: createHash("sha256").update(entries.map(e => e.rawJson + "\n").join("")).digest("hex"),
      expectedEventCount: "2", expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
    const request = { databasePath, scope, descriptor };
    ok(await store.beginHistoricalImport(request)); ok(await store.appendHistoricalEntries({ ...request, startOrdinal: "0", entries }));
    ok(await store.sealHistoricalImport(request)); await attached.binding.dispose();
    const progress = async () => Promise.all(["observer", "reflector"].map(stage => store.readHistoricalStageProgress({ ...request, stage: stage as "observer" | "reflector" }).then(ok)));
    const initial = await progress();
    const ordinaryBefore = ok(await store.readCheckpoint({ databasePath, scope }));
    f.api.runtime.agent.resolveAgentWorkspaceDir = () => "/synthetic/worker";
    f.api.runtime.agent.runEmbeddedAgent = async (p: NativeStageParams) => {
      assert.equal(registering, false, "registration cannot invoke a model");
      const body = JSON.parse(p.prompt); calls.push(body.stage);
      assert.deepEqual(body.provenance, { kind: "historical_snapshot", acceptance: "acceptance_unknown" });
      const tools = f.registrations.tools.factory(p); assert.ok(tools);
      const event = { runId: p.runId, sessionId: p.sessionId, provider: "synthetic", model: "synthetic", systemPrompt: p.extraSystemPrompt,
        prompt: p.prompt, historyMessages: [], imagesCount: 0, tools };
      f.registrations.llm_input(event, { agentId: p.agentId, sessionId: p.sessionId, sessionKey: p.sessionKey });
      const evidence = { modelCallStarted: f.registrations.model_call_started, modelCallEnded: f.registrations.model_call_ended } as Parameters<typeof responsesTurn>[1];
      responsesTurn(p,evidence,1);
      const ids = body.stage === "observer" ? body.sourceMetadata.map((s: any) => s.sourceId) : body.observations.map((o: any) => o.id);
      await tools[1].execute("synthetic-record", { outcome: "complete", records: [{ text: `Synthetic registration ${body.stage} evidence.`,
        importance: "high", proposedClassification: { state: "not_configured" },
        [body.stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: ids }] });
      responsesTurn(p,evidence,2);
      return clean(p, event, tools);
    };
    const binding = { ...native,
      createWorkCoordinator: (...args: Parameters<typeof native.createWorkCoordinator>) => { coordinators++; return native.createWorkCoordinator(...args); },
      async renderCurrentMemory(r: Parameters<typeof native.renderCurrentMemory>[0]) { renders++; return native.renderCurrentMemory(r); },
      async prepareMaintenanceCandidate(r: Parameters<typeof native.prepareMaintenanceCandidate>[0]) { candidates++; return native.prepareMaintenanceCandidate(r); },
      runtimeStore: { ...store, async discoverScopes(r: Parameters<typeof store.discoverScopes>[0]) {
        const reply = await store.discoverScopes(r);
        return mismatch && reply.status === "ok" && reply.result.status !== "not_found"
          ? { ...reply, result: { ...reply.result, scopes: reply.result.scopes.map(item => ({ ...item, scope: { ...item.scope, [mismatch!]: "synthetic-mismatch" } })) } } : reply;
      } },
    };
    function register() {
      registering = true;
      try {
        assert.equal(registerCapturePlugin(f.api, { environment: target, loadSdk: async () => f.sdk, loadBinding: () => binding,
          createTelemetry(enabled) {
            const telemetry = createTelemetry(enabled);
            return { ...telemetry, begin(operation) { const span = telemetry.begin(operation); return { end(completion) { outcomes.push([operation, completion]); span.end(completion); } }; } };
          },
          createDrive(context) {
            factoryCalls++; assert.equal(registering, true); assert.ok(Object.isFrozen(context));
            assert.deepEqual(Object.keys(context).sort(), ["binding", "defaultDrive", "diagnostic", "telemetry", "workers"]);
            assert.equal(context.binding, binding); assert.equal(typeof context.defaultDrive, "function");
            const historical = createHistoricalStageDriver({ descriptor, binding: context.binding, workers: context.workers,
              diagnostic: context.diagnostic, telemetry: context.telemetry });
            // Pilot-only selector: the exact target never falls back on a generation/epoch mismatch.
            return async driveContext => {
              if (targetKeys.every(k => driveContext.dispatch.scope[k] === scope[k])) return historical(driveContext);
              defaults++; return context.defaultDrive(driveContext);
            };
          },
        }), undefined);
      } finally { registering = false; }
      return hostScheduler(false);
    }
    async function drain(transport: ReturnType<typeof hostScheduler>, from = 0) {
      for (let i = from; i < transport.jobs.length; i++) {
        assert.ok(i < from + 8, "finite registered service pass budget");
        if (!transport.jobs[i].started && !transport.jobs[i].canceled) await transport.jobs[i].run();
      }
    }
    const transport = register();
    assert.equal(factoryCalls, 1); assert.equal(coordinators, 0); assert.deepEqual(calls, []); assert.equal(outcomes.length, 0);
    assert.deepEqual(await progress(), initial);
    f.registrations.service.start({ scheduler: transport.scheduler });
    assert.equal(coordinators, 1); assert.equal(transport.jobs.length, 0); assert.deepEqual(calls, []);
    const engine = f.registrations.engine.factory();
    assert.deepEqual(await engine.bootstrap({ ...activation, sessionTarget: activation }), { bootstrapped: false, reason: "background_wake_requested" });
    assert.deepEqual(calls, []); await drain(transport);
    assert.deepEqual(calls, ["observer", "reflector"], JSON.stringify(warnings)); assert.equal(factoryCalls, 1); assert.equal(defaults, 0);
    assert.equal(renders, 0); assert.equal(candidates, 0, "historical caught_up never enters ordinary maintenance");
    const headers = async (kind: "observation" | "reflection") => ok(await store.readHistoricalRecordHeaders({ ...request, kind, cut: null, after: null, limit: 64 }));
    const observations = await headers("observation"), reflections = await headers("reflection");
    assert.equal(observations.headers.length, 1); assert.equal(reflections.headers.length, 1);
    const observation = ok(await store.readHistoricalRecordBody({ ...request, cut: observations.cut, header: observations.headers[0] }));
    const reflection = ok(await store.readHistoricalRecordBody({ ...request, cut: reflections.cut, header: reflections.headers[0] }));
    assert.deepEqual(reflection.record.derivation, { kind: "reflection", observationIds: [observation.header.id] });
    assert.equal(observation.record.derivation.kind, "observation");
    if (observation.record.derivation.kind !== "observation") assert.fail();
    assert.equal(observation.record.derivation.sources.length, 2);
    for (const header of [observation.header, reflection.header]) assert.deepEqual(header.origin, { kind: "historical_snapshot", acceptance: "acceptance_unknown" });
    const completed = await progress();
    assert.deepEqual(completed[0].cursor, { stage: "observer", nextOrdinal: "2", fragment: null });
    assert.deepEqual(completed[1].cursor, { stage: "reflector", after: observation.header.coordinate });
    assert.deepEqual(completed.map(p => p.revision), ["1", "1"]);
    assert.deepEqual(completed.map(p => p.lastResult?.recordIds), [[observation.header.id], [reflection.header.id]]);
    assert.deepEqual(ok(await store.readCheckpoint({ databasePath, scope })), ordinaryBefore);
    assert.deepEqual(outcomes.filter(([op]) => op === "observer" || op === "reflector"),
      [["observer", { outcome: "saved", records: 1 }], ["reflector", { outcome: "saved", records: 1 }]]);
    assert.deepEqual(warnings, []);
    for (const key of ["nativeGeneration", "pluginScopeEpoch"] as const) {
      mismatch = key; const from = transport.jobs.length;
      f.registrations.agent_turn_prepare({}, activation); await drain(transport, from);
      assert.equal(defaults, 0, `${key} mismatch must not silently use defaultDrive`);
      assert.deepEqual(calls, ["observer", "reflector"]); assert.deepEqual(await progress(), completed);
      assert.equal(warnings.at(-1), "OM_STAGE_PREPARATION_REFUSED");
    }
    mismatch = undefined;
    // A different native session under the logical key delegates to the actual default driver.
    const unrelatedFrom = transport.jobs.length;
    f.setSession("unrelated"); await engine.commitTurn(f.turn("unrelated-accepted", "unrelated"));
    const unrelated = await attach("unrelated"); assert.equal(unrelated.status, "attached"); if (unrelated.status !== "attached") assert.fail();
    try {
      const [other] = await unrelated.binding.discoverScopes(); assert.notEqual(other.sessionId, scope.sessionId);
      const input = await unrelated.binding.forScope(other).prepareObserver(); assert.ok(input);
      ok(await store.commitObserver({ databasePath, scope: other, input, batchId: "synthetic-empty", records: [] }));
    } finally { await unrelated.binding.dispose(); }
    await drain(transport, unrelatedFrom);
    assert.equal(defaults, 1); assert.equal(renders, 2); assert.equal(candidates, 0);
    assert.deepEqual(calls, ["observer", "reflector"]);
    const closed = f.registrations.service.stop(); assert.equal(f.registrations.dispose(), closed); await closed;
    const before = transport.jobs.length;
    f.registrations.agent_turn_prepare({}, activation); assert.equal(transport.jobs.length, before);
    assert.deepEqual(await engine.bootstrap({ ...activation, sessionTarget: activation }), { bootstrapped: false, reason: "background_unavailable" });
    f.setSession("old"); const reopened = register(); assert.equal(factoryCalls, 2);
    f.registrations.service.start({ scheduler: reopened.scheduler }); assert.equal(coordinators, 2); assert.equal(reopened.jobs.length, 0);
    f.registrations.agent_turn_prepare({}, activation); await drain(reopened);
    assert.deepEqual(await progress(), completed); assert.deepEqual(calls, ["observer", "reflector"]);
    assert.equal(defaults, 1); assert.equal(renders, 2); assert.equal(candidates, 0);
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});
