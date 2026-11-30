import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { HistoricalDescriptor, HistoricalInputEntry, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { StageCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import type { WorkDispatch } from "@efpiva/observational-memory/work-coordinator";
import { addonPath, captureFixture, target } from "./host/capture-test-fixture.ts";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionScopeAccess } from "./host/session-access.ts";
import { createHistoricalStageDriver } from "./historical-stage-driver.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { StageDriverDiagnostic } from "./stage-driver.ts";
import type { StageWorkerRefusalDetail } from "./stage-publication.ts";
import { clean, responsesTurn } from "./stage-worker-test-fixture.ts";
import { createNativeStageWorkers } from "./workers.ts";
import type { NativeStageResult } from "./workers.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import { DatabaseSync } from "../../core/src/test-fixtures/sqlite-subprocess.ts";

export const native = loadNativeBinding(addonPath);
export function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
type Stage = "observer" | "reflector";
export async function historicalFixture(options: {
  count?: number;
  entries?: HistoricalInputEntry[];
  empty?: Stage | "both";
  noSubmission?: boolean;
  inputEvent?: "missing" | "changed";
  unclean?: boolean;
  telemetry?: TelemetryObserver;
  store?: (store: RuntimeStore) => RuntimeStore;
  beforeModel?: (stage: Stage, f: Awaited<ReturnType<typeof historicalFixture>>) => Promise<void>;
  returned?: (result: NativeStageResult, stage: Stage) => NativeStageResult;
} = {}) {
  const f = await captureFixture(); const consumer = f.consumer(); await consumer.commitTurn(f.turn());
  f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
  const store = options.store?.(native.runtimeStore) ?? native.runtimeStore;
  const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
    host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
  assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
  const binding = attached.binding, [scope] = await binding.discoverScopes(), access = binding.forScope(scope);
  const entries = options.entries ?? Array.from({ length: options.count ?? 2 }, (_, i): HistoricalInputEntry => ({
    rawJson: JSON.stringify({ type: "message", id: `native-${i}`, parentId: null, timestamp: "1970-01-02T10:17:36.789Z",
      message: { role: i % 2 ? "assistant" : "user", content: i % 2 ? [{ type: "text", text: `historical ${i}` }] : `historical ${i}`, timestamp: 123456789, ...(i % 2 ? { stopReason: "error", errorMessage: "historical failed attempt" } : {}) } }),
    native: { entryId: `native-${i}`, parentEntryId: null, timestamp: { kind: "unix_millis", value: "123456789" } },
  }));
  const descriptor: HistoricalDescriptor = { scope, importId: "history", sourceFormat: "openclaw-2026.11.5/session-v3",
    snapshotDigest: createHash("sha256").update(entries.map(e => e.rawJson + "\n").join("")).digest("hex"), expectedEventCount: String(entries.length),
    expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
  const request = { databasePath: binding.identity.databasePath, scope, descriptor };
  ok(await native.runtimeStore.beginHistoricalImport(request));
  for (let i = 0; i < entries.length; i += 16) ok(await native.runtimeStore.appendHistoricalEntries({ ...request, startOrdinal: String(i), entries: entries.slice(i, i + 16) }));
  ok(await native.runtimeStore.sealHistoricalImport(request));
  const calls: Stage[] = [], requests: StageCandidateRequest[] = [], prompts: any[] = [], diagnostics: StageDriverDiagnostic[] = [];
  const workers = createNativeStageWorkers({ config: f.config, signal: f.controller.signal, binding: native, environment: target,
    host: { profileApi: f.api, currentConfig: f.host.currentConfig, resolveAgentWorkspaceDir: () => "/synthetic/worker",
      resolveDefaultModelForAgent: () => ({ provider: "synthetic", model: "synthetic" }),
      async runEmbeddedAgent(p) {
        const body = JSON.parse(p.prompt), stage: Stage = body.stage; calls.push(stage); prompts.push(body);
        const tools = workers.toolFactory(p); assert.ok(tools);
        const event = { runId: p.runId, sessionId: p.sessionId, provider: "synthetic", model: "synthetic", systemPrompt: p.extraSystemPrompt,
          prompt: options.inputEvent === "changed" ? p.prompt + " " : p.prompt, historyMessages: [], imagesCount: 0, tools };
        if (options.inputEvent !== "missing") workers.inputObserver(event, { agentId: p.agentId, sessionId: p.sessionId, sessionKey: p.sessionKey });
        responsesTurn(p, workers, 1);
        await options.beforeModel?.(stage, result);
        const ids = stage === "observer" ? body.sourceMetadata.map((s: any) => s.sourceId) : body.observations.map((o: any) => o.id);
        if (!options.noSubmission) await tools[1].execute("synthetic-record", { outcome: "complete", records: options.empty === stage || options.empty === "both" ? []
          : [{ text: `Synthetic historical ${stage} evidence.`, importance: "high", proposedClassification: { state: "not_configured" },
            [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: ids }] });
        responsesTurn(p, workers, 2);
        const receipt = clean(p, event, tools);
        return options.unclean ? { ...receipt, meta: { ...receipt.meta, aborted: true } } : receipt;
      } } });
  const details: (StageWorkerRefusalDetail | undefined)[] = [];
  const makeDriver = (supplied = descriptor) => createHistoricalStageDriver({ descriptor: supplied, binding: { ...native, runtimeStore: store },
    diagnostic: (code, detail) => { diagnostics.push(code); details.push(detail); }, telemetry: options.telemetry, workers: { async runStage(request, policy, opts) {
      requests.push(request); const r = await workers.runStage(request, policy, opts); return options.returned?.(r, request.stage) ?? r;
    } } });
  const driver = makeDriver();
  const made = native.createWorkCoordinator(1); assert.equal(made.status, "ok"); if (made.status !== "ok") assert.fail();
  const owner = made.coordinator; const woken = owner.wake(scope); assert.equal(woken.status, "ok"); if (woken.status !== "ok") assert.fail();
  let dispatch = woken.dispatches[0];
  const result = { f, consumer, store, binding, access, scope, descriptor, request, entries, workers, calls, requests, prompts, diagnostics, details, driver, makeDriver,
    context(override: Partial<SessionScopeAccess> = {}): ServiceDriveContext {
      return { dispatch, access: { ...access, ...override }, binding, signal: binding.signal, check() { assert.equal(binding.signal.aborted, false); }, refresh() {
        const r = owner.refresh(dispatch.attempt); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.dispatch;
      } };
    },
    finish(outcome: "yield" | "failed" | "caught_up"): readonly WorkDispatch[] {
      const r = owner.finish(dispatch.attempt, outcome); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail();
      if (r.dispatches.length) dispatch = r.dispatches[0]; return r.dispatches;
    },
    wake() { const r = owner.wake(scope); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); if (r.dispatches.length) dispatch = r.dispatches[0]; return r.dispatches; },
    async progress(stage: Stage) { return ok(await native.runtimeStore.readHistoricalStageProgress({ ...request, stage })); },
    async dispositions() {
      const pages = [];
      for (let i = 0; i < entries.length; i += 16) pages.push(...ok(await native.runtimeStore.readHistoricalDispositions({ ...request, startOrdinal: String(i), limit: 16 })));
      return pages;
    },
    async records(kind: "observation" | "reflection") {
      const page = ok(await native.runtimeStore.readHistoricalRecordHeaders({ ...request, kind, cut: null, after: null, limit: 64 }));
      return Promise.all(page.headers.map(header => native.runtimeStore.readHistoricalRecordBody({ ...request, cut: page.cut, header }).then(ok)));
    },
    async ordinary() {
      const scoped = { databasePath: request.databasePath, scope }, window = { ...scoped, processingStart: "0" };
      const db = new DatabaseSync(request.databasePath);
      const ordinaryRows = db.prepare("SELECT (SELECT COUNT(*) FROM records) AS records, (SELECT COUNT(*) FROM record_positions) AS positions, (SELECT COUNT(*) FROM vectors) AS vectors, (SELECT COUNT(*) FROM membership_events) AS memberships, (SELECT COUNT(*) FROM projection_manifests) AS manifests, (SELECT COUNT(*) FROM projection_heads) AS heads").get(); db.close();
      return Promise.all([ordinaryRows, native.runtimeStore.read({ ...scoped, advancementId: "accepted" }), native.runtimeStore.readCheckpoint(scoped),
        native.runtimeStore.readStageProgress({ ...window, stage: "observer" }), native.runtimeStore.readStageProgress({ ...window, stage: "reflector" }),
        native.runtimeStore.prepareObserver({ ...window, maxBytes: 8388608 }), native.runtimeStore.prepareReflector({ ...window, limit: 64, maxBytes: 2097152 }),
        native.runtimeStore.readWindowMemory({ ...window, maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 }), native.runtimeStore.readProjectionState(scoped)]);
    },
    async close() { owner.close(); await workers.dispose(); await binding.dispose(); await consumer.dispose(); await f.clean(); },
  };
  return result;
}
