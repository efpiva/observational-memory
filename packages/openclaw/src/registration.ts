import { id } from "@efpiva/observational-memory/admission-wire";
import { loadPackagedNativeBinding } from "@efpiva/observational-memory/bridge";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { OmConfig } from "./config.ts";
import { createInstalledMemoryDriver } from "./installed-memory-driver.ts";
import type { HistoryIntakeModuleLoader } from "./host/history-intake.ts";
import { createAcceptedCapture } from "./host/accepted-capture.ts";
import type { CaptureHost, PublicCaptureSdk } from "./host/accepted-capture.ts";
import { own, PLUGIN_ID, refuse } from "./host/capture-data.ts";
import { selectHostProfile } from "./host/profile.ts";
import type { HostEnvironment } from "./host/profile.ts";
import { sourceActivation, turnStartActivation } from "./host/session-activation.ts";
import type { SessionActivation } from "./host/session-access.ts";
import { MemoryService } from "./service.ts";
import { createTelemetry } from "./telemetry.ts";
import { createInspectionController } from "./inspection.ts";
import type { ServiceOptions, ServiceScheduler } from "./service.ts";
import { createStageDriver } from "./stage-driver.ts";
import { serializeWorkerRefusalDetail } from "./stage-worker-diagnostics.ts";
import type { StageWorkerRefusalDetail } from "./stage-worker-diagnostics.ts";
import { createMaintenancePass } from "./maintenance-pass.ts";
import { createMemoryDriver } from "./memory-driver.ts";
import { createNativeStageWorkers } from "./workers.ts";
import { createActorRecall } from "./recall.ts";
import type { DiagnosticSink } from "@efpiva/observational-memory/diagnostics";
import { createProjectionEngineManager } from "./projection-engine.ts";
import type { MemoryPromptSdk } from "./projection-engine.ts";
import type { ProjectionSdk } from "./host/projection-native-source.ts";

type Facade = Record<string, any>;
async function loadPublicSdk(): Promise<PublicCaptureSdk> {
  // Public subpaths only. Variable specifiers permit typechecking this package
  // before the optional host SDK is installed beside a disposable fixture.
  const routingPath = "openclaw/plugin-sdk/routing", storePath = "openclaw/plugin-sdk/session-store-runtime", corePath = "openclaw/plugin-sdk/core";
  const [routing, store, core] = await Promise.all([import(routingPath), import(storePath), import(corePath)]);
  for (const [owner, name] of [[routing, "parseAgentSessionKey"], [store, "resolveSessionStoreBackupPaths"], [core, "delegateCompactionToRuntime"]] as const) {
    if (typeof owner[name] !== "function") refuse();
  }
  return Object.freeze({ parseAgentSessionKey: routing.parseAgentSessionKey.bind(routing),
    resolveSessionStoreBackupPaths: store.resolveSessionStoreBackupPaths.bind(store),
    delegateCompactionToRuntime: core.delegateCompactionToRuntime.bind(core) });
}
export interface RegistrationDependencies {
  readonly environment?: HostEnvironment;
  readonly loadSdk?: () => Promise<PublicCaptureSdk>;
  readonly createTelemetry?: typeof createTelemetry;
  readonly loadBinding?: (diagnosticSink?: DiagnosticSink) => NativeBinding;
  readonly loadProjectionSdk?: () => Promise<ProjectionSdk>;
  readonly loadMemoryPromptSdk?: () => Promise<MemoryPromptSdk>;
  /** Trusted public SDK transport seam. Never operator/model configuration. */
  readonly loadHistoryIntakeModule?: HistoryIntakeModuleLoader;
  readonly createDrive?: (context: Readonly<{
    binding: NativeBinding;
    workers: ReturnType<typeof createNativeStageWorkers>;
    defaultDrive: ServiceOptions["drive"];
    diagnostic: (code: string, detail?: StageWorkerRefusalDetail) => void;
    telemetry: ReturnType<typeof createTelemetry>;
  }>) => ServiceOptions["drive"];
}
/** Internal enabled-registration body shared with local synthetic-host qualification.
 * The public index owns configuration admission and keeps installed opt-in closed.
 * This is the same service/capture/worker composition, not an alternate drive. */
export function registerEnabledCapturePlugin(apiValue: unknown, config: OmConfig, dependencies: RegistrationDependencies = {}): void {
  const api = apiValue as Facade;
  if (!api || api.id !== PLUGIN_ID || !config.enabled || !config.worker) return refuse();
  const worker = config.worker;
  const profile = selectHostProfile(api, worker, dependencies.environment);
  if (profile.status !== "selected") throw new Error(`OM_${profile.code.toUpperCase()}`);
  const runtime = api.runtime, agent = runtime.agent, session = agent.session, lifecycle = api.lifecycle;
  const host: CaptureHost = Object.freeze({
    profileApi: { ...api }, currentConfig: runtime.config.current.bind(runtime.config),
    resolveStateDir: runtime.state.resolveStateDir.bind(runtime.state),
    resolveStorePath: session.resolveStorePath.bind(session), getSessionEntryAsync: session.getSessionEntryAsync.bind(session),
    signal: lifecycle.signal,
  });
  const registerService = api.registerService.bind(api), registerEngine = api.registerContextEngine.bind(api);
  const registerTool = api.registerTool.bind(api), on = api.on.bind(api);
  const registerLifecycle = lifecycle.registerRuntimeLifecycle.bind(lifecycle), onDispose = lifecycle.onDispose.bind(lifecycle);
  const warn = typeof api.logger?.warn === "function" ? api.logger.warn.bind(api.logger) : undefined;
  const diagnostic = (code: string, detail?: StageWorkerRefusalDetail) => {
    try {
      const serialized = code === "OM_STAGE_WORKER_REFUSED" && detail ? serializeWorkerRefusalDetail(detail) : undefined;
      warn?.(serialized ? `${code} ${serialized}` : code);
    } catch { /* Diagnostics confer no authority. */ }
  };
  const telemetry = (dependencies.createTelemetry ?? createTelemetry)(config.telemetry.enabled);
  const storeDiagnostic: DiagnosticSink = event => {
    diagnostic(`OM_STORE_DIAGNOSTIC ${JSON.stringify(event)}`);
    telemetry.store(event);
  };
  // Package-local artifact only. No build/download or alternate implementation.
  const binding = dependencies.loadBinding ? dependencies.loadBinding(storeDiagnostic)
    : loadPackagedNativeBinding(storeDiagnostic);
  let sdk: Promise<PublicCaptureSdk> | undefined;
  const loadSdk = () => sdk ??= (dependencies.loadSdk ?? loadPublicSdk)();
  const workers = createNativeStageWorkers({ config, binding, signal: host.signal, environment: dependencies.environment,
    host: { profileApi: host.profileApi, currentConfig: host.currentConfig,
      resolveAgentWorkspaceDir: agent.resolveAgentWorkspaceDir.bind(agent), runEmbeddedAgent: agent.runEmbeddedAgent.bind(agent),
      resolveDefaultModelForAgent: runtime.modelConfig.resolveDefaultModelForAgent.bind(runtime.modelConfig) } });
  // The admitted configuration selects the existing finite drive. Default-off
  // retains legacy capture/results; there is still only one service/coordinator.
  const defaultDrive = config.backfill.enabled ? createInstalledMemoryDriver()
    : createMemoryDriver({ extraction: createStageDriver({ binding, workers, diagnostic, telemetry }),
      maintenance: createMaintenancePass({ binding, workers, config, diagnostic, telemetry }), diagnostic });
  const drive = dependencies.createDrive
    ? dependencies.createDrive(Object.freeze({ binding, workers, defaultDrive, diagnostic, telemetry })) : defaultDrive;
  const historicalObserverPreparation = Object.freeze({ inspectJson: binding.inspectJson.bind(binding),
    prepareSourceFields: binding.prepareSourceFields.bind(binding), planHistoricalFragments: binding.planHistoricalFragments.bind(binding),
    renderHistoricalFragment: binding.renderHistoricalFragment.bind(binding) });
  const memory = new MemoryService({ host, config, environment: dependencies.environment,
    loadSdk, loadStore: async () => binding.runtimeStore, loadMemoryView: async () => binding,
    loadHistoricalObserverPreparation: async () => historicalObserverPreparation,
    loadOwnerMemorySelection: async () => ({ selectOwnerMemoryOrientation: binding.selectOwnerMemoryOrientation.bind(binding) }),
    loadOwnerMemoryRendering: async () => ({ renderOwnerCurrentMemory: binding.renderOwnerCurrentMemory.bind(binding) }),
    loadInstalledObserverCandidate: async () => ({ prepareInstalledObserverCandidate: binding.prepareInstalledObserverCandidate.bind(binding) }),
    installedObserverWorkers: workers,
    loadInstalledReflectorCandidate: async () => ({ prepareInstalledReflectorCandidate: binding.prepareInstalledReflectorCandidate.bind(binding) }),
    installedReflectorWorkers: workers,
    loadInstalledMaintenanceCandidate: async () => ({ prepareInstalledMaintenanceCandidate: binding.prepareInstalledMaintenanceCandidate.bind(binding) }),
    installedMaintenanceWorkers: workers,
    loadOwnerMaintenanceComparison: async () => ({ compareOwnerMaintenance: binding.compareOwnerMaintenance.bind(binding) }),
    loadHistoryIntakeModule: dependencies.loadHistoryIntakeModule,
    createWorkCoordinator: binding.createWorkCoordinator.bind(binding), drive, diagnostic, telemetry });
  const recall = createActorRecall({ host, config, environment: dependencies.environment,
    loadSdk, loadStore: async () => binding.runtimeStore });
  const projection = createProjectionEngineManager({ host, config, environment: dependencies.environment,
    loadSdk, loadStore: async () => binding.runtimeStore, loadMemoryView: async () => binding, binding,
    loadOwnerMemoryRendering: async () => ({ renderOwnerCurrentMemory: binding.renderOwnerCurrentMemory.bind(binding) }),
    loadProjectionSdk: dependencies.loadProjectionSdk, loadMemoryPromptSdk: dependencies.loadMemoryPromptSdk, diagnostic });
  const inspection = createInspectionController({ host, config, environment: dependencies.environment,
    loadSdk, loadStore: async () => binding.runtimeStore, serviceStatus: () => memory.status(), telemetryStatus: () => telemetry.status() });
  const registerGatewayMethod = api.registerGatewayMethod.bind(api);
  const inspectionOptions = { scope: "operator.write", profileAccess: "required", sessionAccess: { mode: "write" } };
  registerGatewayMethod("observational-memory.status", inspection.status, inspectionOptions);
  registerGatewayMethod("observational-memory.inspect", inspection.inspect, inspectionOptions);
  function wake(activation: Readonly<SessionActivation>): boolean { return memory.wake(activation); }
  const consumer = createAcceptedCapture({ host, config, environment: dependencies.environment,
    diagnostic, loadStore: async () => binding.runtimeStore, loadSdk, onCaptured(activation) { wake(activation); },
    retireAfterClose(activation, retire) {
      const readsClosed = recall.invalidate(activation), projectionsClosed = projection.invalidate(activation), inspectionClosed = inspection.invalidate(activation);
      return memory.invalidate(activation, async () => { await Promise.all([readsClosed, projectionsClosed, inspectionClosed]); await retire(); });
    } });
  let disposing: Promise<void> | undefined;
  function dispose(): Promise<void> {
    if (disposing) return disposing;
    memory.stop(); recall.stop(); projection.stop(); inspection.stop();
    // Export closure is supervised independently from all memory-effect joins.
    const telemetryClosed = telemetry.shutdown();
    disposing = (async () => {
      const results = await Promise.allSettled([memory.dispose(), workers.dispose(), consumer.dispose(), recall.dispose(), projection.dispose(), inspection.dispose(), telemetryClosed]);
      if (results.some(r => r.status === "rejected")) throw new Error("OM_DISPOSE_FAILED");
    })();
    return disposing;
  }
  async function cleanup(params: unknown): Promise<void> {
    const reason = own(params, "reason");
    if (reason === "reset" || reason === "new") return; // No reset cancellation or waiting.
    if (reason !== "disable" && reason !== "restart" && reason !== "delete") throw new Error("OM_CLEANUP_REFUSED");
    const value = own(params, "sessionKey");
    if (value === undefined) {
      if (reason === "delete") throw new Error("OM_CLEANUP_REFUSED");
      await dispose(); return;
    }
    const key = id(value);
    // All owners close admission synchronously before any one is awaited.
    const results = await Promise.allSettled([consumer.cleanup(params), memory.invalidateKey(key), recall.invalidateKey(key), projection.invalidateKey(key), inspection.invalidateKey(key)]);
    if (results.some(r => r.status === "rejected")) throw new Error("OM_CLEANUP_REFUSED");
  }
  registerTool(workers.toolFactory, { optional: true, names: [...workers.toolOptions.names] });
  registerTool(recall.toolFactory, { optional: true, names: [...recall.toolOptions.names] });
  on("agent_turn_prepare", (_event: unknown, context: unknown): void => {
    try {
      const activation = turnStartActivation(context, worker);
      if (!activation) return;
      // This hook normally has no invocation capability. Honor an explicit one
      // only at notification admission; background work owns its own lifetime.
      const invocation = own(context, "hookInvocation");
      if (invocation !== undefined) {
        const assertActive = own(invocation, "assertActive");
        if (typeof assertActive !== "function") return refuse();
        assertActive.call(invocation);
      }
      wake(activation);
    } catch { diagnostic("OM_SOURCE_ACTIVATION_REFUSED"); }
  });
  on("llm_input", workers.inputObserver);
  on("before_message_write", workers.messageObserver);
  on("model_call_started", workers.modelCallStarted);
  on("model_call_ended", workers.modelCallEnded);
  registerService({ id: PLUGIN_ID, apiVersion: 2,
    start(context: { scheduler: ServiceScheduler }) { void telemetry.start(); memory.start(context?.scheduler); }, stop: dispose });
  registerEngine(PLUGIN_ID, () => {
    const callbacks = projection.createEngine();
    return ({
    info: { id: PLUGIN_ID, name: "Observational Memory (background stages)", version: "0.1.0",
      ownsCompaction: true, transcriptSemantics: { currentTurnFence: "before-current-turn-entry-v1",
        turnAdvancementIdempotency: "atomic-idempotent-v1" } },
    async bootstrap(params: unknown) {
      try {
        const activation = sourceActivation(params, worker);
        if (!activation) return { bootstrapped: false, reason: "not_source_target" };
        return { bootstrapped: false, reason: wake(activation) ? "background_wake_requested" : "background_unavailable" };
      } catch { diagnostic("OM_SOURCE_ACTIVATION_REFUSED"); return { bootstrapped: false, reason: "source_activation_refused" }; }
    },
    ingest: consumer.ingest, ingestBatch: consumer.ingestBatch, afterTurn: consumer.afterTurn,
    commitTurn: consumer.commitTurn, assemble: callbacks.assemble, compact: callbacks.compact,
    // Per-engine disposal closes only its callbacks, never shared capture/service.
    dispose: callbacks.dispose,
  });
  });
  registerLifecycle({ id: PLUGIN_ID, cleanup, dispose });
  on("session_end", consumer.sessionEnd);
  onDispose(dispose);
}
