import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { OwnerMaintenanceBatch, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import { registerCapturePlugin } from "./index.ts";
import { registerEnabledCapturePlugin } from "./registration.ts";
import { parseOmConfig } from "./config.ts";
import { addonPath, captureFixture, target } from "./host/capture-test-fixture.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { hostScheduler } from "./service-test-scheduler.ts";
import { clean, responsesTurn } from "./stage-worker-test-fixture.ts";
import { driveMaintenance } from "./maintenance-worker-test-fixture.ts";
import type { createNativeStageWorkers, NativeStageParams } from "./workers.ts";

function ok<T>(reply: RuntimeResult<T>): T {
  assert.equal(reply.status, "ok", JSON.stringify(reply));
  if (reply.status !== "ok") assert.fail();
  return reply.result;
}
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };

// The public entry still refuses opt-in. This calls the exact enabled-registration
// body used by that entry, not createDrive, a private importer or a replacement
// service. Only the public host/SDK and model transport are synthetic.
for (const conversationAccess of [false, true]) test(`installed normal registration body: ${conversationAccess ? "ordered stages, both maintenance kinds and reopen" : "model policy denial preserves captured input"}`, async () => {
  const f = await captureFixture({ enabled: true }), native = loadNativeBinding(addonPath), store = native.runtimeStore;
  const warnings: string[] = [], stages: string[] = [], orientations: number[] = [], pressureKinds: string[] = [];
  let historyReads = 0, legacyWrites = 0, observerWrites = 0, reflectorWrites = 0, comparisons = 0, coordinators = 0;
  let registering = false;
  const transportErrors: string[] = [], maintenanceReceipts: OwnerMaintenanceBatch[] = [];
  try {
    f.api.pluginConfig.memory = { pressureTokens: 1, targetTokens: 1 };
    const parsed = parseOmConfig(f.api.pluginConfig); if (parsed.status !== "enabled") assert.fail();
    const config = parsed.config;
    f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: conversationAccess };
    f.api.logger = { warn(line: string) { warnings.push(line); } };
    // Prove the public activation gate has not been bypassed or relaxed.
    assert.throws(() => registerCapturePlugin(f.api), /^Error: OM_BACKFILL_NOT_READY$/);
    assert.deepEqual(f.registrations, {});
    const raw = f.turn();
    const first = { ...raw, admission: { ...raw.admission, effectiveParentId: "retained-1" },
      messages: [{ role: "user", content: raw.messages[0].content }, { role: "assistant", content: [{ type: "text", text: "answer" }] }] };
    first.admission.rawSeq = 2; first.admission.activeMessagePosition = 2;
    first.terminal.rawSeq = 3; first.terminal.activeMessagePosition = 3;
    const events = [
      { type: "message", id: "retained-0", parentId: null, message: { role: "user", content: "earliest retained evidence" } },
      { type: "message", id: "retained-1", parentId: "retained-0", message: { role: "assistant", content: [{ type: "text", text: "retained response" }] } },
      { type: "message", id: first.admission.entryId, parentId: "retained-1", message: first.messages[0] },
      { type: "message", id: first.terminal.entryId, parentId: first.admission.entryId, message: first.messages[1] },
    ];
    f.api.runtime.agent.resolveAgentWorkspaceDir = function() { assert.equal(this, f.api.runtime.agent); return "/synthetic/worker"; };
    f.api.runtime.modelAuth.resolveApiKeyForProvider = () => assert.fail("no credentials may be resolved");
    f.api.runtime.agent.runEmbeddedAgent = async function(p: NativeStageParams) {
      assert.equal(this, f.api.runtime.agent); assert.equal(registering, false);
      const body = JSON.parse(p.prompt); stages.push(body.stage);
      const hooks = {
        toolFactory: f.registrations.tools.factory, inputObserver: f.registrations.llm_input,
        messageObserver: f.registrations.before_message_write,
        modelCallStarted: f.registrations.model_call_started, modelCallEnded: f.registrations.model_call_ended,
      } as ReturnType<typeof createNativeStageWorkers>;
      if (body.stage.endsWith("_maintenance")) return driveMaintenance(p, hooks, async c => {
        const result = await c.call(`record_${body.stage}`, { outcome: "complete", additions: [], changes: [] });
        assert.equal(result.status, "complete", JSON.stringify(result));
        c.turn([{ type: "text", text: "done" }]); return c.finish();
      }, { provider: "synthetic", model: "synthetic" }).catch(error => { transportErrors.push(String(error)); throw error; });
      const tools = hooks.toolFactory(p); assert.ok(tools);
      const event = { runId: p.runId, sessionId: p.sessionId, provider: p.provider, model: p.model,
        systemPrompt: p.extraSystemPrompt, prompt: p.prompt, historyMessages: [], imagesCount: 0, tools };
      hooks.inputObserver(event, p); responsesTurn(p, hooks, 1);
      const observer = body.stage === "observer";
      if (observer) {
        orientations.push(body.orientation.length);
        if (orientations.length === 1) {
          assert.ok(p.prompt.includes("earliest retained evidence"));
          assert.ok(!p.prompt.includes("accepted é"), "first dispatch must not jump to the activation capture");
        } else assert.ok(p.prompt.includes("accepted é"));
      }
      const ids = observer ? body.sourceFields.sources.map((s: { sourceId: string }) => s.sourceId)
        : body.observations.map((o: { id: string }) => o.id);
      const result = await tools[1].execute("record", { outcome: "complete", records: [{
        text: `Synthetic registered ${body.stage} evidence`, importance: "high", proposedClassification: { state: "not_configured" },
        [observer ? "sourceEntryIds" : "supportingObservationIds"]: ids,
      }] });
      assert.ok(!result.content[0].text.includes('"status":"error"'), result.content[0].text);
      responsesTurn(p, hooks, 2); return clean(p, event, tools);
    };
    const binding = { ...native,
      createWorkCoordinator: (...args: Parameters<typeof native.createWorkCoordinator>) => { coordinators++; return native.createWorkCoordinator(...args); },
      async compareOwnerMaintenance(r: Parameters<typeof native.compareOwnerMaintenance>[0]) { comparisons++; return native.compareOwnerMaintenance(r); },
      async prepareInstalledMaintenanceCandidate(r: Parameters<typeof native.prepareInstalledMaintenanceCandidate>[0]) { pressureKinds.push(r.recordKind); return native.prepareInstalledMaintenanceCandidate(r); },
      runtimeStore: { ...store,
        async publishOwnerMaintenance(r: Parameters<typeof store.publishOwnerMaintenance>[0]) {
          const result = await store.publishOwnerMaintenance(r);
          maintenanceReceipts.push(ok(result)); return result;
        },
        async commitObserver(r: Parameters<typeof store.commitObserver>[0]) { legacyWrites++; return store.commitObserver(r); },
        async commitReflector(r: Parameters<typeof store.commitReflector>[0]) { legacyWrites++; return store.commitReflector(r); },
        async commitInstalledHistoricalObserver(r: Parameters<typeof store.commitInstalledHistoricalObserver>[0]) { observerWrites++; return store.commitInstalledHistoricalObserver(r); },
        async commitInstalledObserver(r: Parameters<typeof store.commitInstalledObserver>[0]) {
          const checkpoint = ok(await store.readCheckpoint({ databasePath: r.databasePath, scope: r.scope }));
          assert.equal(checkpoint.current, checkpoint.start, "historical-only progress never invents accepted-source coverage");
          observerWrites++; return store.commitInstalledObserver(r);
        },
        async commitOwnerReflector(r: Parameters<typeof store.commitOwnerReflector>[0]) { reflectorWrites++; return store.commitOwnerReflector(r); },
      },
    };
    function register() {
      registering = true;
      try {
        registerEnabledCapturePlugin(f.api, config, { environment: target, loadBinding: () => binding, loadSdk: async () => f.sdk,
          async loadHistoryIntakeModule(specifier) {
            assert.equal(specifier, "openclaw/plugin-sdk/session-store-runtime");
            const module = { async loadTranscriptEvents(request: unknown) {
              assert.equal(this, module); historyReads++;
              assert.deepEqual(request, { ...activation, storePath: f.legacyStore }); return events;
            } };
            return module;
          } });
      } finally { registering = false; }
      return hostScheduler(false);
    }
    async function drain(transport: ReturnType<typeof hostScheduler>, from = 0) {
      for (let i = from; i < transport.jobs.length; i++) {
        assert.ok(i < from + 16, "finite registration drain budget");
        const job = transport.jobs[i]; if (!job.started && !job.canceled) await job.run();
      }
    }
    const transport = register();
    assert.equal(coordinators, 0); assert.equal(stages.length, 0); assert.equal(historyReads, 0);
    f.registrations.service.start({ scheduler: transport.scheduler });
    assert.equal(coordinators, 1); assert.equal(transport.jobs.length, 0);
    const engine = f.registrations.engine.factory();
    assert.deepEqual(await engine.commitTurn(first), { status: "committed" });
    assert.equal(historyReads, 0, "foreground capture never reads full history or invokes workers");
    assert.equal(stages.length, 0);
    await drain(transport);
    const attached = await createSessionAccess(activation, { host: f.host, config, environment: target,
      loadSdk: async () => f.sdk, loadStore: async () => store });
    if (attached.status !== "attached") assert.fail();
    let completed: unknown;
    let readState: () => Promise<unknown>;
    try {
      const scopes = await attached.binding.discoverScopes(), scope = scopes.find(s => s.nativeGeneration !== null)!;
      const scoped = { databasePath: attached.binding.identity.databasePath, scope };
      const owned = { ...scoped, expected: ok(await store.readMemoryOwnerBinding(scoped)) };
      const history = ok(await store.readBackfillImport(owned)); assert.ok(history); assert.equal(history.storage.sealed, true);
      assert.equal(history.storage.storedEventCount, "2"); assert.equal(historyReads, 1);
      readState = async () => ({ observer: ok(await store.readInstalledObserverProgress(owned)), reflector: ok(await store.readOwnerReflectorProgress(owned)),
        history: ok(await store.readInstalledHistoricalObserverProgress({ ...owned, scope: history.storage.descriptor.scope, descriptor: history.storage.descriptor })) });
      completed = await readState();
      const checkpoint = ok(await store.readCheckpoint(scoped));
      assert.equal(checkpoint.current, conversationAccess ? "1" : checkpoint.start, "only the actually examined activation advances accepted coverage");
      const records = ok(await store.readOwnerRecordHeaders({ ...owned, after: null, upperRevision: null, limit: 64, maxBytes: 2 * 1024 * 1024 }));
      assert.equal(records.headers.length, conversationAccess ? 4 : 0, JSON.stringify({ stages, warnings, completed, comparisons, observerWrites, reflectorWrites, transportErrors }));
      if (conversationAccess) {
        assert.deepEqual(stages.filter(s => !s.endsWith("_maintenance")), ["observer", "reflector", "observer", "reflector"]);
        assert.deepEqual(orientations, [0, 2]);
        assert.ok(stages.includes("observation_maintenance")); assert.ok(stages.includes("reflection_maintenance"));
        assert.ok(pressureKinds.includes("observation") && pressureKinds.includes("reflection"));
        assert.equal(comparisons, 4); assert.equal(observerWrites, 2); assert.equal(reflectorWrites, 2);
        assert.deepEqual(maintenanceReceipts.map(r => [r.attempt.kind, r.outcome]), [
          ["observation", "no_progress"], ["reflection", "no_progress"],
          ["observation", "no_progress"], ["reflection", "no_progress"],
        ]);
        for (const receipt of maintenanceReceipts) assert.deepEqual(ok(await store.readOwnerMaintenanceBatch({
          ...scoped, owner: receipt.attempt.owner, window: receipt.attempt.window, batchId: receipt.batchId, expectedDigest: receipt.digest,
        })), receipt);
        const sources = records.headers.flatMap(h => h.lineage).filter(e => e.kind === "terminal");
        assert.ok(sources.some(e => e.reference.scope.nativeGeneration === null));
        assert.ok(sources.some(e => e.reference.scope.nativeGeneration !== null));
      } else {
        assert.equal(stages.length, 0); assert.equal(observerWrites, 0); assert.equal(reflectorWrites, 0); assert.equal(comparisons, 0);
      }
      assert.equal(legacyWrites, 0);
      // Context prerequisites are not complete. Preserve all raw input and never
      // present historical-only progress as permission to remove it.
      const assembled = await engine.assemble(first); assert.equal(assembled.messages, first.messages);
    } finally { await attached.binding.dispose(); }
    await f.registrations.dispose();
    const reopened = register(); f.registrations.service.start({ scheduler: reopened.scheduler });
    const before = [...stages], writesBefore = observerWrites + reflectorWrites, maintenanceBefore = maintenanceReceipts.length;
    for (let i = 0; i < 2; i++) {
      const from = reopened.jobs.length; f.registrations.agent_turn_prepare({}, activation); await drain(reopened, from);
    }
    assert.deepEqual(stages, before); assert.equal(historyReads, 1);
    assert.equal(observerWrites + reflectorWrites, writesBefore); assert.equal(maintenanceReceipts.length, maintenanceBefore);
    assert.deepEqual(await readState!(), completed);
    assert.ok(!warnings.includes("OM_SERVICE_LOOKUP_FAILED"), JSON.stringify(warnings));
  } finally { await f.registrations.dispose?.(); await f.clean(); }
});
