import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { OwnerMaintenanceBatch, RuntimeResult, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import { registerCapturePlugin } from "./index.ts";
import { parseOmConfig } from "./config.ts";
import { addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { hostScheduler } from "./service-test-scheduler.ts";
import { clean, responsesTurn } from "./stage-worker-test-fixture.ts";
import { driveMaintenance } from "./maintenance-worker-test-fixture.ts";
import type { createNativeStageWorkers, NativeStageParams } from "./workers.ts";
import { projectionAssemblyEstimate, projectionCarrier } from "./host/projection-content.ts";

function ok<T>(reply: RuntimeResult<T>): T {
  assert.equal(reply.status, "ok", JSON.stringify(reply));
  if (reply.status !== "ok") assert.fail();
  return reply.result;
}
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
function assertAdditiveContext(result: { messages: readonly unknown[]; estimatedTokens: number; systemPromptAddition?: string }, raw: readonly unknown[]) {
  const messages = JSON.parse(JSON.stringify(result.messages));
  assert.equal(messages.length, raw.length + 1, "one additive carrier, no raw removal");
  assert.deepEqual(messages.slice(1), raw, "all raw/current messages retain their content and order");
  const carrier = messages[0].content[0].text as string;
  assert.ok(carrier.startsWith("<om-context-v2>")); assert.ok(carrier.endsWith("</om-context-v2>"));
  assert.equal(result.estimatedTokens, projectionAssemblyEstimate(result.messages, result.systemPromptAddition));
  return carrier;
}

// Public entrypoint, real addon/store and registered service/worker composition.
// Only the public host/SDK and model transport are synthetic.
for (const { conversationAccess, recentTokens, bookkeepingGap = false } of [
  { conversationAccess: true, recentTokens: undefined, bookkeepingGap: true },
  { conversationAccess: false, recentTokens: undefined },
  { conversationAccess: true, recentTokens: undefined },
  { conversationAccess: true, recentTokens: 1 },
  { conversationAccess: true, recentTokens: 50 },
]) test(`installed public registration: ${conversationAccess ? `restart after Observer, ${bookkeepingGap ? "terminal 10 / bookkeeping 11 / user 12" : "ordered stages"}, pressure and recent target ${recentTokens ?? "default"}` : "model policy denial preserves captured input"}`, async t => {
  const f = await captureFixture({ enabled: true }), native = loadNativeBinding(addonPath), store = native.runtimeStore;
  const warnings: string[] = [], stages: string[] = [], orientations: number[] = [], pressureKinds: string[] = [];
  let historyReads = 0, legacyWrites = 0, observerWrites = 0, reflectorWrites = 0, comparisons = 0, coordinators = 0, legacyProjectionReads = 0;
  let registering = false, refuseOwnerRead = false, refuseExposureCheckpoint = false, refuseSelectionRead = false;
  let interruptReflector = conversationAccess, refuseCorrespondence = false, invalidCorrespondence = false, retainedNativePrefix = false, reflectorHeld = false;
  const reflectorEntered = gate(), reflectorRelease = gate();
  let holdRendering: { entered: ReturnType<typeof gate>; release: ReturnType<typeof gate> } | undefined;
  let afterRendering: (() => void) | undefined;
  const transportErrors: string[] = [], maintenanceReceipts: OwnerMaintenanceBatch[] = [];
  let committedHistory: unknown;
  const scheduledScopes: (string | null)[] = [];
  let schedulerCounts: { liveCount: number; pendingCount: number } | undefined;
  try {
    f.api.pluginConfig.memory = { pressureTokens: 1, targetTokens: 1 };
    if (recentTokens !== undefined) f.api.pluginConfig.context = { recentTokens };
    const parsed = parseOmConfig(f.api.pluginConfig); if (parsed.status !== "enabled") assert.fail();
    const config = parsed.config;
    f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: conversationAccess };
    f.api.logger = { warn(line: string) { warnings.push(line); } };
    const raw = f.turn();
    const first = { ...raw, admission: { ...raw.admission, effectiveParentId: "retained-1" },
      messages: [{ role: "user", content: raw.messages[0].content }, { role: "assistant", content: [{ type: "text", text: "answer" }] }] };
    first.admission.rawSeq = bookkeepingGap ? 9 : 2; first.admission.activeMessagePosition = bookkeepingGap ? 9 : 2;
    first.terminal.rawSeq = bookkeepingGap ? 10 : 3; first.terminal.activeMessagePosition = bookkeepingGap ? 10 : 3;
    const second = { ...first, advancementKey: "accepted-second",
      admission: { ...first.admission, entryId: "user-second", effectiveParentId: bookkeepingGap ? "bookkeeping-11" : first.terminal.entryId, logicalTurnId: "logical-second", rawSeq: bookkeepingGap ? 12 : 4, activeMessagePosition: bookkeepingGap ? 12 : 4 },
      terminal: { ...first.terminal, entryId: "terminal-second", effectiveParentId: "user-second", rawSeq: bookkeepingGap ? 13 : 5, activeMessagePosition: bookkeepingGap ? 13 : 5 },
      messages: [{ role: "user", content: "accepted é second turn" }, { role: "assistant", content: [{ type: "text", text: "second answer" }] }] };
    const visibleTurns = [first];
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
      const body = JSON.parse(p.prompt);
      if (body.stage === "reflector" && interruptReflector && (!bookkeepingGap || orientations.length === 2)) {
        interruptReflector = false; reflectorHeld = true; reflectorEntered.release(); await reflectorRelease.promise;
        throw new Error("synthetic host interrupted before Reflector commit");
      }
      stages.push(body.stage);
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
        } else {
          assert.ok(!p.prompt.includes("earliest retained evidence"), "committed historical input is never dispatched again");
          assert.ok(p.prompt.includes("accepted é"));
          if (orientations.length === 2) assert.ok(!p.prompt.includes("second turn"), "live input remains ordered");
          if (orientations.length === 3) assert.ok(p.prompt.includes("accepted é second turn"));
        }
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
      async renderOwnerCurrentMemory(r: Parameters<typeof native.renderOwnerCurrentMemory>[0]) {
        if (holdRendering) { const held = holdRendering; held.entered.release(); await held.release.promise; }
        const result = await native.renderOwnerCurrentMemory(r); afterRendering?.(); return result;
      },
      createWorkCoordinator: (...args: Parameters<typeof native.createWorkCoordinator>) => {
        coordinators++; schedulerCounts = undefined;
        const made = native.createWorkCoordinator(...args); if (made.status !== "ok") return made;
        const owner = made.coordinator;
        return { ...made, coordinator: { ...owner,
          wake(scope: RuntimeScope) { scheduledScopes.push(scope.nativeGeneration); return owner.wake(scope); },
          finish(attempt: string, outcome: WorkOutcome) {
            const result = owner.finish(attempt, outcome);
            if (result.status === "ok") schedulerCounts = { liveCount: result.liveCount, pendingCount: result.pendingCount };
            return result;
          },
        } };
      },
      async compareOwnerMaintenance(r: Parameters<typeof native.compareOwnerMaintenance>[0]) { comparisons++; return native.compareOwnerMaintenance(r); },
      async prepareInstalledMaintenanceCandidate(r: Parameters<typeof native.prepareInstalledMaintenanceCandidate>[0]) { pressureKinds.push(r.recordKind); return native.prepareInstalledMaintenanceCandidate(r); },
      runtimeStore: { ...store,
        async discoverScopes(r: Parameters<typeof store.discoverScopes>[0]) {
          const result = await store.discoverScopes(r);
          if (result.status !== "ok" || result.result.status === "not_found") return result;
          return { ...result, result: { ...result.result, scopes: [...result.result.scopes].sort((a, b) =>
            Number(a.scope.nativeGeneration !== null) - Number(b.scope.nativeGeneration !== null)) } };
        },
        async readProjectionState(r: Parameters<typeof store.readProjectionState>[0]) {
          legacyProjectionReads++; return store.readProjectionState(r);
        },
        async readCheckpoint(r: Parameters<typeof store.readCheckpoint>[0]) {
          return refuseExposureCheckpoint ? { wireVersion: 3 as const, status: "error" as const, code: "STORAGE_FAILURE" as const } : store.readCheckpoint(r);
        },
        async readSelectedProjection(r: Parameters<typeof store.readSelectedProjection>[0]) {
          return refuseSelectionRead ? { wireVersion: 3 as const, status: "error" as const, code: "STORAGE_FAILURE" as const } : store.readSelectedProjection(r);
        },
        async readOwnerRecordBound(r: Parameters<typeof store.readOwnerRecordBound>[0]) {
          return refuseOwnerRead ? { wireVersion: 3 as const, status: "error" as const, code: "STORAGE_FAILURE" as const } : store.readOwnerRecordBound(r);
        },
        async publishOwnerMaintenance(r: Parameters<typeof store.publishOwnerMaintenance>[0]) {
          const result = await store.publishOwnerMaintenance(r);
          maintenanceReceipts.push(ok(result)); return result;
        },
        async commitObserver(r: Parameters<typeof store.commitObserver>[0]) { legacyWrites++; return store.commitObserver(r); },
        async commitReflector(r: Parameters<typeof store.commitReflector>[0]) { legacyWrites++; return store.commitReflector(r); },
        async commitInstalledHistoricalObserver(r: Parameters<typeof store.commitInstalledHistoricalObserver>[0]) { observerWrites++; return store.commitInstalledHistoricalObserver(r); },
        async commitInstalledObserver(r: Parameters<typeof store.commitInstalledObserver>[0]) {
          const checkpoint = ok(await store.readCheckpoint({ databasePath: r.databasePath, scope: r.scope }));
          assert.equal(checkpoint.current, String(observerWrites - 1), "accepted coverage advances only once per completed live batch");
          observerWrites++; return store.commitInstalledObserver(r);
        },
        async commitOwnerReflector(r: Parameters<typeof store.commitOwnerReflector>[0]) { reflectorWrites++; return store.commitOwnerReflector(r); },
      },
    };
    function register() {
      registering = true;
      try {
        registerCapturePlugin(f.api, { environment: target, loadBinding: () => binding, loadSdk: async () => f.sdk,
          loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition: () => "native workspace guidance" }),
          loadProjectionSdk: async () => ({
            SessionTranscriptReadFenceError: class extends Error {},
            async readSessionTranscriptVisibleMessageDelta(r) {
              assert.equal(r.sessionId, activation.sessionId); assert.equal(r.storePath, f.legacyStore);
              if (invalidCorrespondence) return { kind: "invalid" };
              if (refuseCorrespondence) return { kind: "missing" };
              const accepted = visibleTurns.flatMap(t => t.messages.map((message, i) => ({
                entryId: i === 0 ? t.admission.entryId : t.terminal.entryId,
                parentId: i === 0 ? t.admission.effectiveParentId : t.terminal.effectiveParentId,
                message, role: message.role,
              })));
              const entries = [...(retainedNativePrefix ? events.slice(0, 2).map(e => ({
                entryId: e.id, parentId: e.parentId, message: e.message, role: e.message.role,
              })) : []), ...accepted].map((entry, i) => ({ ...entry, seq: i + 1 }));
              const start = r.cursor === undefined ? 0 : Number(r.cursor), page = entries.slice(start, start + r.maxMessages);
              return { kind: "page", cursor: String(start + page.length), entries: page,
                hasMore: start + page.length < entries.length,
                serializedBytes: page.reduce((n, entry) => n + Buffer.byteLength(JSON.stringify(entry)), 0) };
            },
          }),
          async loadHistoryIntakeModule(specifier) {
            assert.equal(specifier, "openclaw/plugin-sdk/session-store-runtime");
            const module = { async loadTranscriptEvents(request: unknown) {
              assert.equal(this, module); historyReads++;
              assert.deepEqual(request, { ...activation, storePath: f.legacyStore });
              return bookkeepingGap ? [...events, { type: "custom", id: "bookkeeping-11", parentId: first.terminal.entryId, customType: "model-snapshot", data: { timestamp: 0, provider: "synthetic", modelApi: "openai-responses", modelId: "synthetic" } }] : events;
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
    let transport = register();
    assert.equal(coordinators, 0); assert.equal(stages.length, 0); assert.equal(historyReads, 0);
    f.registrations.service.start({ scheduler: transport.scheduler });
    assert.equal(coordinators, 1); assert.equal(transport.jobs.length, 0);
    let engine = f.registrations.engine.factory();
    assert.deepEqual(await engine.commitTurn(first), { status: "committed" });
    assert.equal(historyReads, 0, "foreground capture never reads full history or invokes workers");
    assert.equal(stages.length, 0);
    if (conversationAccess) {
      let running: Promise<unknown> | undefined;
      for (let i = 0; i < transport.jobs.length && !reflectorHeld; i++) {
        assert.ok(i < 16, "finite host scheduler budget before interruption");
        running = transport.jobs[i].run();
        await Promise.race([reflectorEntered.promise, running]);
      }
      assert.equal(reflectorHeld, true, JSON.stringify({ stages, warnings, observerWrites, reflectorWrites, transportErrors }));
      assert.equal(observerWrites, bookkeepingGap ? 2 : 1); assert.equal(reflectorWrites, bookkeepingGap ? 1 : 0); assert.equal(historyReads, 1);
      assert.deepEqual(stages.filter(s => !s.endsWith("_maintenance")), bookkeepingGap ? ["observer", "reflector", "observer"] : ["observer"], "prior Observer work is durable before interrupted handoff");
      if (!bookkeepingGap) await t.test("historical owner memory is additive before any accepted checkpoint", async () => {
        const rawContext = { ...first, messages: [...events.map(e => e.message), { role: "user", content: "current before live examination" }], tokenBudget: 100000 };
        const snapshot = structuredClone(rawContext.messages);
        const result = await engine.assemble(rawContext);
        assert.ok(assertAdditiveContext(result, snapshot).includes("Synthetic registered observer evidence"));
        assert.deepEqual(rawContext.messages, snapshot, "history-only assembly does not mutate caller input");
      });
      const interrupted = await createSessionAccess(activation, { host: f.host, config, environment: target,
        loadSdk: async () => f.sdk, loadStore: async () => store });
      if (interrupted.status !== "attached") assert.fail();
      try {
        const scope = (await interrupted.binding.discoverScopes()).find(s => s.nativeGeneration !== null)!;
        const scoped = { databasePath: interrupted.binding.identity.databasePath, scope };
        const expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
        const imported = ok(await store.readBackfillImport(owned)); assert.ok(imported);
        const progress = ok(await store.readInstalledHistoricalObserverProgress({ ...owned,
          scope: imported.storage.descriptor.scope, descriptor: imported.storage.descriptor }));
        assert.equal(progress.revision, "1");
        assert.equal(ok(await store.readOwnerReflectorProgress(owned)).revision, bookkeepingGap ? "1" : "0", "durable handoff is pending at restart");
        assert.equal(ok(await store.readCheckpoint(scoped)).current, bookkeepingGap ? "1" : "0", "history cannot invent live coverage");
        committedHistory = progress;
      } finally { await interrupted.binding.dispose(); }
      const closing = f.registrations.dispose(); reflectorRelease.release();
      await running; await closing;
      assert.equal(reflectorWrites, bookkeepingGap ? 1 : 0, "stopped service cannot publish held Reflector");
      transport = register(); f.registrations.service.start({ scheduler: transport.scheduler });
      engine = f.registrations.engine.factory();
      visibleTurns.push(second);
      assert.deepEqual(await engine.commitTurn(second), { status: "committed" }, "ordinary accepted turn wakes reopened service/store");
      // ACK/storage is independent of inference. The scheduler has not run yet.
      const saved = await createSessionAccess(activation, { host: f.host, config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
      if (saved.status !== "attached") assert.fail();
      try {
        const scope = (await saved.binding.discoverScopes()).find(s => s.nativeGeneration !== null)!;
        const scoped = { databasePath: saved.binding.identity.databasePath, scope };
        const captures = ok(await store.page({ ...scoped, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 1024 * 1024 }));
        assert.deepEqual(captures.targets.map(c => JSON.parse(c.messagesJson)), [first.messages, second.messages]);
        assert.equal(ok(await store.readInstalledObserverProgress({ ...scoped, expected: ok(await store.readMemoryOwnerBinding(scoped)) })).revision, bookkeepingGap ? "1" : "0", "second capture ACK does not wait for inference");
      } finally { await saved.binding.dispose(); }
    }
    await drain(transport);
    const attached = await createSessionAccess(activation, { host: f.host, config, environment: target,
      loadSdk: async () => f.sdk, loadStore: async () => store });
    if (attached.status !== "attached") assert.fail();
    let completed: unknown;
    let readState: () => Promise<unknown>;
    try {
      const scopes = await attached.binding.discoverScopes(), scope = scopes.find(s => s.nativeGeneration !== null)!;
      assert.equal(scopes.length, 2, "capture and linked historical source remain discoverable");
      assert.equal(scopes.filter(s => s.nativeGeneration === null).length, 1);
      assert.ok(scheduledScopes.length > 0);
      assert.ok(scheduledScopes.every(generation => generation !== null), "linked history is never a separate runnable route");
      assert.deepEqual(schedulerCounts, { liveCount: 0, pendingCount: conversationAccess ? 0 : 1 },
        "actual native coordinator drains successful capture, but preserves blocked capture");
      const scoped = { databasePath: attached.binding.identity.databasePath, scope };
      const owned = { ...scoped, expected: ok(await store.readMemoryOwnerBinding(scoped)) };
      const history = ok(await store.readBackfillImport(owned)); assert.ok(history); assert.equal(history.storage.sealed, true);
      assert.equal(history.storage.storedEventCount, "2"); assert.equal(historyReads, 1);
      readState = async () => ({ observer: ok(await store.readInstalledObserverProgress(owned)), reflector: ok(await store.readOwnerReflectorProgress(owned)),
        history: ok(await store.readInstalledHistoricalObserverProgress({ ...owned, scope: history.storage.descriptor.scope, descriptor: history.storage.descriptor })) });
      completed = await readState();
      if (conversationAccess) assert.deepEqual((completed as any).history, committedHistory, "reopen preserves the exact committed historical receipt");
      const checkpoint = ok(await store.readCheckpoint(scoped));
      const acceptedReceipts = ok(await store.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
      assert.equal(checkpoint.current, acceptedReceipts.receipts.at(-1)?.capturedRevision ?? checkpoint.start, JSON.stringify({ stages, warnings, completed, comparisons, observerWrites, reflectorWrites, transportErrors }));
      const records = ok(await store.readOwnerRecordHeaders({ ...owned, after: null, upperRevision: null, limit: 64, maxBytes: 2 * 1024 * 1024 }));
      assert.equal(records.headers.length, conversationAccess ? 6 : 0, JSON.stringify({ stages, warnings, completed, comparisons, observerWrites, reflectorWrites, transportErrors }));
      if (conversationAccess) {
        assert.deepEqual(stages.filter(s => !s.endsWith("_maintenance")), ["observer", "reflector", "observer", "reflector", "observer", "reflector"]);
        assert.deepEqual(orientations, [0, 2, 4]);
        assert.ok(stages.includes("observation_maintenance")); assert.ok(stages.includes("reflection_maintenance"));
        assert.ok(pressureKinds.includes("observation") && pressureKinds.includes("reflection"));
        assert.equal(comparisons, 6); assert.equal(observerWrites, 3); assert.equal(reflectorWrites, 3);
        assert.deepEqual(maintenanceReceipts.map(r => [r.attempt.kind, r.outcome]), [
          ["observation", "no_progress"], ["reflection", "no_progress"],
          ["observation", "no_progress"], ["reflection", "no_progress"],
          ["observation", "no_progress"], ["reflection", "no_progress"],
        ]);
        for (const receipt of maintenanceReceipts) assert.deepEqual(ok(await store.readOwnerMaintenanceBatch({
          ...scoped, owner: receipt.attempt.owner, window: receipt.attempt.window, batchId: receipt.batchId, expectedDigest: receipt.digest,
        })), receipt);
        const captures = ok(await store.page({ ...scoped, afterRevision: checkpoint.start, upperRevision: checkpoint.current,
          limit: 64, maxBytes: 1024 * 1024 }));
        assert.equal(captures.hasMore, false); assert.equal(captures.targets.length, 2);
        assert.deepEqual(captures.targets.map(t => JSON.parse(t.messagesJson)), [first.messages, second.messages], "both accepted payloads remain durably recallable, in order");
        const receipts = ok(await store.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
        assert.deepEqual(receipts.receipts.map(r => [r.ordinal, r.target.advancementId]), [["1", first.advancementKey], ["2", second.advancementKey]]);
        if (bookkeepingGap) assert.deepEqual(receipts.receipts.map(r => [r.target.admission.anchor.sequence, r.target.terminal.sequence]), [["9", "10"], ["12", "13"]]);
        const sources = records.headers.flatMap(h => h.lineage).filter(e => e.kind === "terminal");
        assert.ok(sources.some(e => e.reference.scope.nativeGeneration === null));
        assert.ok(sources.some(e => e.reference.scope.nativeGeneration !== null));
      } else {
        assert.equal(stages.length, 0); assert.equal(observerWrites, 0); assert.equal(reflectorWrites, 0); assert.equal(comparisons, 0);
      }
      assert.equal(legacyWrites, 0);
      const compactParams = { ...first, abortSignal: new AbortController().signal };
      assert.equal(await engine.compact(compactParams), compactParams, "common memory with no owner-cut replacement delegates the original native request");
      assert.equal(legacyProjectionReads, 0, "accepted common examination cannot authorize legacy source-graph preparation");
      assert.equal(ok(await store.readSelectedProjection(scoped)).selected, null, "common compaction saves no legacy selection");
      // Missing input-budget evidence cannot be replaced by configured soft targets.
      const assembled = await engine.assemble(first); assert.equal(assembled.messages, first.messages);
      const params = { ...first, messages: [
        { role: "user", content: "unmatched leading" }, ...visibleTurns.flatMap(t => t.messages),
        { role: "assistant", content: [{ type: "toolCall", id: "pending", name: "untouched", arguments: {} }] },
        { role: "user", content: "current message" },
      ], tokenBudget: 100000 };
      const snapshot = structuredClone(params.messages), result = await engine.assemble(params);
      if (conversationAccess) {
        const removedMessages = recentTokens === 1 ? 4 : recentTokens === 50 ? 2 : 0;
        await t.test(removedMessages ? "positive replacement keeps whole recent exchanges and unmatched/current input" : "small complete turns inside the default recent budget remain raw with additive context", () => {
          // Both completed exchanges fit the default target. The intermediate
          // target fits exactly the newest complete exchange, not both turns.
          const bytes = (value: unknown) => Buffer.byteLength(JSON.stringify(value));
          assert.ok(Math.ceil((2 + bytes(second.messages)) / 4) <= 50);
          assert.ok(Math.ceil((2 + bytes(second.messages) + bytes(first.messages)) / 4) > 50);
          assert.equal(result.messages.length, snapshot.length - removedMessages + 1);
          assert.deepEqual(JSON.parse(JSON.stringify(result.messages.filter((m: any) => !JSON.stringify(m).includes("<om-context-v2>")))), [snapshot[0], ...snapshot.slice(1 + removedMessages)], "only whole older proven turns may be removed; recent, unmatched, pending and current input retain order and content");
          assert.deepEqual(params.messages, snapshot, "caller input is not mutated");
          assert.equal(result.systemPromptAddition, "native workspace guidance");
        });
        const carrier = result.messages[removedMessages ? 1 : 0].content[0].text;
        assert.ok(carrier.startsWith("<om-context-v2>")); assert.ok(carrier.endsWith("</om-context-v2>"));
        assert.ok(carrier.includes("Synthetic registered observer evidence")); assert.ok(carrier.includes("Synthetic registered reflector evidence"));
        const ownerSnapshot = ok(await store.readOwnerActiveMemorySnapshot({ ...scoped, owner: owned.expected.owner,
          window: owned.expected.activeWindow, upperRevision: null }));
        const bodies = await Promise.all(ownerSnapshot.active.map(async ({ header }) => {
          const body = ok(await store.readOwnerRecordBound({ ...scoped, header, upperRevision: ownerSnapshot.cut, maxBytes: 2 * 1024 * 1024 }));
          assert.ok(body); return body;
        }));
        const rendered = await native.renderOwnerCurrentMemory({ snapshot: ownerSnapshot, bodies });
        assert.equal(rendered.status, "owner_rendered"); if (rendered.status !== "owner_rendered") assert.fail();
        assert.equal(carrier, projectionCarrier(rendered.result.text), "actor carrier is the complete canonical owner cut, not bounded orientation");
        assert.equal(result.estimatedTokens, projectionAssemblyEstimate(result.messages, result.systemPromptAddition));
        const secondEngine = f.registrations.engine.factory();
        try {
          for (let i = 0; i < 2; i++) {
            const again = await secondEngine.assemble({ ...params, messages: structuredClone(result.messages) });
            assert.equal(JSON.stringify(again.messages), JSON.stringify(result.messages), "cloned two-stage reassembly adds no second carrier");
          }
        } finally { await secondEngine.dispose(); }
        const again = await engine.assemble(params); assert.equal(again.messages.length, result.messages.length);
        await t.test("missing replacement proof still permits authorized additive context", async () => {
          refuseCorrespondence = true;
          try { assert.equal(assertAdditiveContext(await engine.assemble(params), snapshot), carrier); }
          finally { refuseCorrespondence = false; }
        });
        await t.test("ordinary retained-history prefix is additive, not positive replacement", async () => {
          retainedNativePrefix = true;
          try {
            const rawParams = { ...params, messages: [...events.slice(0, 2).map(e => e.message), ...params.messages] };
            const rawSnapshot = structuredClone(rawParams.messages), additive = await engine.assemble(rawParams);
            assert.equal(assertAdditiveContext(additive, rawSnapshot), carrier);
            assert.deepEqual(rawParams.messages, rawSnapshot, "additive assembly does not mutate caller input");
            const repeated = await engine.assemble({ ...rawParams, messages: structuredClone(additive.messages) });
            assert.equal(JSON.stringify(repeated.messages), JSON.stringify(additive.messages), "additive reassembly adds no second carrier");
            for (const tokenBudget of [undefined, 0, additive.estimatedTokens - 1]) {
              assert.equal((await engine.assemble({ ...rawParams, tokenBudget })).messages, rawParams.messages, "additive context must fit the complete actual budget");
            }
            const orphaned = { ...rawParams, messages: [...rawParams.messages, { role: "toolResult", toolCallId: "orphan", toolName: "missing", content: "unmatched result" }] };
            assert.equal((await engine.assemble(orphaned)).messages, orphaned.messages, "additive context cannot bypass invalid tool continuation");
            invalidCorrespondence = true;
            assert.equal((await engine.assemble(rawParams)).messages, rawParams.messages, "invalid source state is not known absence of replacement proof");
            invalidCorrespondence = false;
            refuseOwnerRead = true;
            assert.equal((await engine.assemble(rawParams)).messages, rawParams.messages, "additive context cannot bypass a protected read failure");
            refuseOwnerRead = false;
            afterRendering = () => { refuseExposureCheckpoint = true; };
            assert.equal((await engine.assemble(rawParams)).messages, rawParams.messages, "additive context still requires current exposure authority");
          } finally { retainedNativePrefix = false; invalidCorrespondence = false; refuseOwnerRead = false; afterRendering = undefined; refuseExposureCheckpoint = false; }
        });
        await t.test("absent assembly prefix remains additive despite valid source correspondence", async () => {
          const unrelated = { ...params, messages: [snapshot[0], ...snapshot.slice(-2)] };
          assert.equal(assertAdditiveContext(await engine.assemble(unrelated), unrelated.messages), carrier);
        });
        const ambiguous = { ...params, messages: [...params.messages, first.messages[0]] };
        assert.equal((await engine.assemble(ambiguous)).messages, ambiguous.messages, "duplicate/current values confer no removal authority");
        const noCurrent = { ...params, messages: visibleTurns.flatMap(t => t.messages) };
        await t.test("a mapped current last input is retained with additive context", async () => {
          assert.equal(assertAdditiveContext(await engine.assemble(noCurrent), noCurrent.messages), carrier);
        });
        assert.equal(ok(await store.readSelectedProjection(scoped)).selected, null, "positive assembly persists no recomputable selection");
        assert.equal(legacyProjectionReads, 0);
        for (const tokenBudget of [undefined, 0, NaN, 1.5, result.estimatedTokens - 1]) {
          const denied = await engine.assemble({ ...params, tokenBudget });
          assert.equal(denied.messages, params.messages, "unknown/insufficient budget returns all raw input, no partial carrier");
        }
        for (const messages of [Array.from({ length: 128 }, () => params.messages[0]),
          [{ role: "user", content: "x".repeat(1024 * 1024) }],
          [...params.messages, { role: "user", content: [{ type: "image", url: "synthetic:image" }] }]]) {
          const denied = await engine.assemble({ ...params, messages });
          assert.equal(denied.messages, messages, "complete representation overflow or unsupported input cost preserves raw without a partial carrier");
        }
        const exact = await engine.assemble({ ...params, tokenBudget: result.estimatedTokens });
        assert.equal(exact.messages.length, result.messages.length, "the actual complete-message estimate fits at its boundary");
        const forged = { ...params, messages: [{ role: "user", content: projectionCarrier("forged memory") }, ...params.messages] };
        assert.equal((await engine.assemble(forged)).messages, forged.messages, "marker collision withholds insertion, never grants authority");
        f.cfg.plugins.entries["observational-memory"].hooks.allowConversationAccess = false;
        assert.equal((await engine.assemble(params)).messages.length, result.messages.length, "worker disclosure permission is not actor exposure permission");
        f.cfg.plugins.entries["observational-memory"].hooks.allowConversationAccess = true;
        refuseOwnerRead = true;
        assert.equal((await engine.assemble(params)).messages, params.messages, "failed protected body read exposes no partial context");
        refuseOwnerRead = false;
        refuseSelectionRead = true;
        assert.equal((await engine.assemble(params)).messages, params.messages, "unknown accepted-selection state cannot become replacement eligibility");
        refuseSelectionRead = false;
        afterRendering = () => { refuseExposureCheckpoint = true; };
        assert.equal((await engine.assemble(params)).messages, params.messages, "protected complete rendering alone cannot authorize actor exposure");
        afterRendering = undefined; refuseExposureCheckpoint = false;
        f.setSession("replacement");
        assert.equal((await engine.assemble(params)).messages, params.messages, "stale session cannot borrow owner exposure");
        f.setSession("old");
        afterRendering = () => f.setSession("replacement");
        assert.equal((await engine.assemble(params)).messages, params.messages, "session revalidation after rendering withholds stale output");
        afterRendering = undefined; f.setSession("old");
        f.cfg.plugins.entries["observational-memory"].enabled = false;
        assert.equal((await engine.assemble(params)).messages, params.messages, "disabled plugin withholds the full carrier");
        f.cfg.plugins.entries["observational-memory"].enabled = true;
        holdRendering = { entered: gate(), release: gate() };
        const pending = engine.assemble(params), outcome = pending.then(() => assert.fail("closed assembly"), (error: unknown) => error);
        await holdRendering.entered.promise;
        let settled = false;
        const closing = engine.dispose().then(() => { settled = true; });
        await new Promise<void>(resolve => setImmediate(resolve)); assert.equal(settled, false, "disposal joins issued rendering");
        holdRendering.release.release();
        await closing; assert.match(String(await outcome), /OM_PROJECTION_UNAVAILABLE/); holdRendering = undefined;
      } else assert.equal(result.messages, params.messages, "empty common view exposes nothing");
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
    assert.deepEqual(schedulerCounts, { liveCount: 0, pendingCount: conversationAccess ? 0 : 1 }, "restart and real external wakes preserve the actual settled frontier");
    assert.ok(!warnings.includes("OM_SERVICE_LOOKUP_FAILED"), JSON.stringify(warnings));
  } finally { reflectorRelease.release(); holdRendering?.release.release(); await f.registrations.dispose?.(); await f.clean(); }
});
