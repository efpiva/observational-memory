import { createActorOwnerRecall } from "./actor-owner-recall.ts";
import type { ActorOwnerRecall } from "./actor-owner-recall.ts";
import { counter, id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import { inspection } from "@efpiva/observational-memory/inspection-wire";
import type { Inspection } from "@efpiva/observational-memory/inspection-wire";
import type { OmConfig } from "../config.ts";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { memoryInputBudget } from "@efpiva/observational-memory/memory-view";
import { noteProjection, projectionGuard, projectionReplyReason } from "./projection-diagnostic.ts";
import type { ProjectionFailureNote } from "./projection-diagnostic.ts";
import { createProjectionScopeAccess, ownSelectedProjectionReply } from "./projection-access.ts";
import type { BoundedReplacementProofNotAttempted, ProjectionScopeAccess } from "./projection-access.ts";
import { captureProjectionCommand, validateProjectionReply } from "@efpiva/observational-memory/projection-store-wire";
import type { ProjectionSaveReceipt, SavedProjection } from "@efpiva/observational-memory/projection-store-wire";
import { prepareNativeProjectionSource } from "./projection-native-source.ts";
import { prepareCommonProjectionSource } from "./projection-receipt-source.ts";
import { historyHash } from "./session-history-policy.ts";
import type { AcceptedReceiptSource, CapturedTurn, MemoryOwnerBinding } from "@efpiva/observational-memory/runtime-store";
import type { ProjectionSdk } from "./projection-native-source.ts";
import { ProjectionJsonBudget } from "./projection-source.ts";
import type { CapturedMemoryInput, CurrentMemoryRendering, MemoryOrientationSelection } from "@efpiva/observational-memory/memory-view";
import { createPolicyBoundary } from "../policy/boundary.ts";
import type { EmbeddingGuardRequest, InputManifest, PolicyBoundary, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { embeddingArray, embeddingDigest, EMBEDDING_LIMITS } from "../policy/embedding-binding.ts";
import { createEmbeddingTransport, embeddingConfiguration, embeddingUnavailable, prepareEmbedding } from "./embeddings.ts";
import type { EmbeddingDependencies, EmbeddingResult } from "./embeddings.ts";
import { array, classification, policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import type { BoundCapturedSource, BoundRecord, CapturedSourceHeader, CapturedSourceHeaderLookup, NativeSessionLocator, ObserverInput, ProcessingCheckpoint, ProjectionState, RecordHeader, RecordHeaderLookup, ReflectorInput, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { recordHeader, validateExactReply } from "@efpiva/observational-memory/exact-record-wire";
import { capturedSourceHeader } from "@efpiva/observational-memory/exact-source-wire";
import { captureMembershipCommand, validateMembershipReply } from "@efpiva/observational-memory/membership-store-wire";
import type { ActiveMemorySnapshot, RecordMembership } from "@efpiva/observational-memory/membership-store-wire";
import { RUNTIME_STORE_WIRE_VERSION, captureRuntimeRequest, validateRuntimeReply, projectionState, scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { CaptureHost, PublicCaptureSdk } from "./accepted-capture.ts";
import { own, PLUGIN_ID } from "./capture-data.ts";
import type { HostEnvironment } from "./profile.ts";
import { createSourceEnvironment } from "./source-environment.ts";
import type { CapturePolicySelection } from "./standalone-policy.ts";
import { assertStorageIdentity, existingPath, readBoundStore, readStorageIdentity } from "./storage-identity.ts";
import type { StorageIdentity } from "./storage-identity.ts";
import type { MemoryView } from "@efpiva/observational-memory/stage-candidate";
import { captureVectorCommand, validateVectorReply } from "@efpiva/observational-memory/vector-index-wire";
import type { RecordHeaderPage, VectorMetadataPage, VectorPutOutcome, VectorRanking } from "@efpiva/observational-memory/vector-index-wire";
import { indexHeaderPage, searchHeaderPages, indexItems, indexSpace, ownHeaderSearch, ownIndexPage, verifyIndexEmbedding, INDEX_BYTES } from "./indexing.ts";
import type { HeaderSearchRequest, HeaderSearchResult, IndexDocument, IndexPageRequest, IndexPageResult, IndexUnavailable } from "./indexing.ts";
import { createHistoricalScopeAccess } from "./historical-access.ts";
import type { HistoricalScopeAccess } from "./historical-access.ts";
import type { HistoricalDescriptor } from "@efpiva/observational-memory/runtime-store";
import { intakeSessionHistory } from "./session-history-intake.ts";
import { verifySessionInstalledExtraction } from "./session-installed-extraction.ts";
import type { SessionHistoryIntakeResult } from "./session-history-intake.ts";
import type { HistoryIntakeModuleLoader } from "./history-intake.ts";
import { prepareSessionInstalledObserver } from "./installed-observer-execution.ts";
import { prepareSessionInstalledMaintenance, runSessionInstalledMaintenancePublication, runSessionInstalledReflectorPublication, runSessionInstalledObserverPublication } from "../workers.ts";
import type { createNativeStageWorkers, InstalledObserverPublicationResult, InstalledReflectorPublicationResult } from "../workers.ts";
import { prepareSessionHistoricalObserver } from "./session-history-observer.ts";
import type { SessionHistoricalObserverResult } from "./session-history-observer.ts";
import type { ObserverPreparationBinding } from "./historical-observer-unit.ts";
import { prepareSessionOwnerOrientation } from "./session-owner-orientation.ts";
import { prepareSessionOwnerContext } from "./session-owner-context.ts";
import type { ProtectedOwnerOrientation } from "./session-owner-orientation.ts";
import { readSessionOwnerPressure } from "./session-owner-pressure.ts";
import type { OwnerMemoryPressure } from "./session-owner-pressure.ts";
import { prepareSessionAcceptedDelivery } from "./session-accepted-delivery.ts";
import { prepareSessionOwnerReflector } from "./session-owner-reflector.ts";
import type { ProtectedOwnerReflector } from "./session-owner-reflector.ts";

/** Complete protected evidence at one captured cut, not freshness or model delivery. */
export interface ProtectedMemoryAccounting {
  readonly input: CapturedMemoryInput;
  readonly rendering: CurrentMemoryRendering;
  readonly orientation: MemoryOrientationSelection;
}
/** Historical protected evidence only. No current-native-view, model or exposure grant. */
export interface ProtectedProjectionMemory {
  readonly state: ProjectionState;
  readonly input: CapturedMemoryInput;
  readonly rendering: CurrentMemoryRendering;
}
/** Trusted operational context only. Never accept this structure from model tools. */
export interface SessionActivation { readonly agentId: string; readonly sessionKey: string; readonly sessionId: string; readonly storePath?: string }
export interface SessionInspectionAccess { readInspection(): Promise<Inspection> }
export interface SessionScopeAccess {
  readonly scope: Readonly<RuntimeScope>;
  /** Present only for invocation-bound actors. No maintenance-worker authority. */
  readonly ownerRecall?: ActorOwnerRecall;
  /** Trusted background-only sealed import. No discovery, acquisition or ordinary exposure. */
  forHistoricalImport(descriptor: HistoricalDescriptor): HistoricalScopeAccess;
  readCheckpoint(): Promise<Readonly<ProcessingCheckpoint>>;
  prepareObserver(): Promise<ObserverInput | null>;
  prepareReflector(): Promise<ReflectorInput | null>;
  readOrientation(processingStart: string): Promise<readonly MemoryView[]>;
  /** Background-only captured metadata view. No native-prefix or body-read grant. */
  readActiveMemorySnapshot(processingStart: string): Promise<ActiveMemorySnapshot>;
  /** Background-only complete accounting. No publication or model disclosure. */
  prepareMemoryAccounting(processingStart: string): Promise<ProtectedMemoryAccounting>;
  /** Background-only complete memory at one active-state cut. No disclosure or freshness grant. */
  prepareProjectionMemory(): Promise<ProtectedProjectionMemory>;
  readMemoryMemberships(request: { readonly processingStart: string; readonly cut: string; readonly headers: readonly RecordHeader[] }): Promise<readonly RecordMembership[]>;
  readRecordHeader(recordId: string, upperRevision: string | null): Promise<RuntimeResult<RecordHeaderLookup>>;
  readRecordBound(header: RecordHeader, upperRevision: string): Promise<RuntimeResult<BoundRecord | null>>;
  readSourceHeader(sourceId: string, upperRevision: string | null): Promise<RuntimeResult<CapturedSourceHeaderLookup>>;
  readSourceBound(header: CapturedSourceHeader, upperRevision: string): Promise<RuntimeResult<BoundCapturedSource | null>>;
  exposeRecall<T>(manifest: InputManifest, contentDigest: string, consumer: () => T): Promise<T>;
  /** Background/maintenance only. Unpersisted vectors, never index readiness. */
  embedRecords(request: { readonly recordIds: readonly string[]; readonly upperRevision: string | null; readonly signal?: AbortSignal }): Promise<EmbeddingResult>;
  embedQuery(request: { readonly text: string; readonly signal?: AbortSignal }): Promise<EmbeddingResult>;
  /** Trusted background orchestration only. No corpus readiness or model disclosure. */
  indexMemoryPage(request: IndexPageRequest): Promise<IndexPageResult>;
  searchMemoryHeaders(request: HeaderSearchRequest): Promise<HeaderSearchResult>;
  /** Trusted orchestration supplies the complete prepared inventory, never model citations. */
  createStagePolicy(manifest: InputManifest): PolicyBoundary;
}
export interface SessionAccess {
  readonly locator: Readonly<NativeSessionLocator>;
  readonly identity: StorageIdentity;
  readonly signal: AbortSignal;
  discoverScopes(): Promise<readonly Readonly<RuntimeScope>[]>;
  forScope(scope: RuntimeScope): SessionScopeAccess;
  /** Background-only exact installed activation/mode proof. Metadata only. */
  verifyInstalledExtraction?(scope: RuntimeScope): Promise<"history_first" | "live_only">;
  /** Trusted background-only intake. No body return, stage execution or public route. */
  intakeHistory?(scope: RuntimeScope): Promise<SessionHistoryIntakeResult>;
  /** Trusted source preparation only. No model, publication or advancement grant. */
  prepareHistoricalObserver?(scope: RuntimeScope): Promise<SessionHistoricalObserverResult>;
  /** Trusted background-only exact disclosure pair. No activation or progress writes. */
  prepareInstalledObserverExecution?(scope: RuntimeScope): ReturnType<typeof prepareSessionInstalledObserver>;
  /** Trusted one-unit background publication. Bounded status, no draft resubmission. */
  publishInstalledObserver?(scope: RuntimeScope): Promise<InstalledObserverPublicationResult>;
  /** Background-only common Reflector. One exact owner page and atomic publication. */
  publishInstalledReflector?(scope: RuntimeScope): Promise<InstalledReflectorPublicationResult>;
  /** Fixed background-only one-shot worker ticket; no candidate/grant parameter. */
  prepareInstalledMaintenanceExecution?(scope: RuntimeScope, kind: "observation" | "reflection"): ReturnType<typeof prepareSessionInstalledMaintenance>;
  /** Private finite installed maintenance publication. Never a dispatch route. */
  publishInstalledMaintenance?(scope: RuntimeScope, kind: "observation" | "reflection"): ReturnType<typeof runSessionInstalledMaintenancePublication>;
  /** Service-only owner-bound prior memory. No source, model or disclosure grant. */
  prepareOwnerOrientation?(scope: RuntimeScope): Promise<ProtectedOwnerOrientation>;
  /** Trusted background-only complete owner accounting. No maintenance or disclosure grant. */
  readOwnerMemoryPressure?(scope: RuntimeScope): Promise<OwnerMemoryPressure>;
  /** Service-only exact accepted source unit. No model, publication or advancement grant. */
  prepareInstalledAcceptedDelivery?(scope: RuntimeScope): ReturnType<typeof prepareSessionAcceptedDelivery>;
  /** Service-only frozen original observations. No model or progress-write grant. */
  prepareOwnerReflector?(scope: RuntimeScope): Promise<ProtectedOwnerReflector>;
  /** Foreground-only metadata grant. No body read, stage or store capability. */
  forInspectionScope(scope: RuntimeScope): SessionInspectionAccess;
  /** Present only on callback-owned projection attachments. Ordinary forScope refuses there. */
  forProjectionScope?(scope: RuntimeScope): ProjectionScopeAccess;
  close(): void;
  dispose(): Promise<void>;
}
export interface SessionAccessOptions {
  host: CaptureHost; config: OmConfig; loadSdk(): Promise<PublicCaptureSdk>; loadStore(): Promise<RuntimeStore>;
  environment?: HostEnvironment; policy?: CapturePolicySelection;
  /** Optional trusted pure-native operations. Absence disables accounting. */
  loadMemoryView?(): Promise<Pick<NativeBinding, "renderCurrentMemory" | "selectMemoryOrientation">>;
  /** Trusted background pure owner selector. No registration-time I/O. */
  loadOwnerMemorySelection?(): Promise<Pick<NativeBinding, "selectOwnerMemoryOrientation">>;
  /** Trusted checked complete-owner renderer. Exposure requires a separate grant. */
  loadOwnerMemoryRendering?(): Promise<Pick<NativeBinding, "renderOwnerCurrentMemory">>;
  /** Trusted foreground public-reader seam. Default imports only the public facade. */
  loadProjectionSdk?(): Promise<ProjectionSdk>;
  /** Trusted background public-reader seam. Never operator/model configuration. */
  loadHistoryIntakeModule?: HistoryIntakeModuleLoader;
  /** Trusted packaged pure operations. Absence disables installed preparation. */
  loadHistoricalObserverPreparation?(): Promise<ObserverPreparationBinding>;
  /** Trusted packaged candidate constructor. Not an operator/model permission seam. */
  loadInstalledObserverCandidate?(): Promise<Pick<NativeBinding, "prepareInstalledObserverCandidate">>;
  /** Trusted construction-time worker owner, never caller-selected per wake. */
  installedObserverWorkers?: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledObserver">;
  /** Internal matched native pair and fixed worker owner. No public registration. */
  loadInstalledReflectorCandidate?(): Promise<Pick<NativeBinding, "prepareInstalledReflectorCandidate">>;
  installedReflectorWorkers?: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledReflector">;
  /** Fixed construction-time maintenance worker and checked pair, never tool inputs. */
  installedMaintenanceWorkers?: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledMaintenance">;
  loadInstalledMaintenanceCandidate?(): Promise<Pick<NativeBinding,"prepareInstalledMaintenanceCandidate">>;
  /** Matched pure comparison only. Absence keeps publication unavailable. */
  loadOwnerMaintenanceComparison?(): Promise<Pick<NativeBinding, "compareOwnerMaintenance">>;
  /** Actor-only live native authority. Background stages intentionally omit it. */
  assertActorInvocationCurrent?: () => void;
  /** Projection-only live callback authority. Mutually exclusive with actor mode. */
  assertProjectionInvocationCurrent?: () => void;
  noteProjectionFailure?: ProjectionFailureNote;
  /** Internal test seam, not operator/model configuration. Defaults use real host auth and fetch. */
  embeddingDependencies?: EmbeddingDependencies;
}
export type SessionAttachment = { readonly status: "no_existing_memory" } | { readonly status: "attached"; readonly binding: SessionAccess };
const refuse = (): never => { throw new Error("OM_SESSION_ACCESS_REFUSED"); };
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
function ownedManifest(input: InputManifest, bound: PolicyScope, allowEmptyInventory = false): InputManifest {
  const result = array(input, 128).map(value => {
    const m = plainData(value, ["kind", "id", "scope", "contentDigest", "classification"]);
    if (!["source", "observation", "reflection", "orientation", "search", "read"].includes(m.kind as string)) return refuse();
    const s = policyScope(recorderScope(m.scope, false));
    if (!same(s, bound)) return refuse();
    return Object.freeze({ kind: m.kind as InputManifest[number]["kind"], id: id(m.id), scope: Object.freeze(s),
      contentDigest: id(m.contentDigest), classification: classification(m.classification) });
  });
  if ((!allowEmptyInventory && !result.length) || Buffer.byteLength(JSON.stringify(result)) > 256 * 1024 || new Set(result.map(m => `${m.kind}:${m.id}`)).size !== result.length) return refuse();
  return Object.freeze(result);
}

/** Attachment itself only reopens an existing archive. No acquisition, identity
 * publication or body read. Opt-in intake is a separate background-only operation. */
export async function createSessionAccess(activation: SessionActivation, options: SessionAccessOptions): Promise<SessionAttachment> {
  if (options.assertActorInvocationCurrent && options.assertProjectionInvocationCurrent) return refuse();
  // Own all activation data before loading SDK/storage or awaiting the host.
  const raw = plainData(activation, ["agentId", "sessionKey", "sessionId", "storePath"], ["storePath"]);
  const active = Object.freeze({ agentId: id(raw.agentId), sessionKey: id(raw.sessionKey), sessionId: id(raw.sessionId),
    ...(raw.storePath === undefined ? {} : { storePath: text(raw.storePath, 4096) }) });
  const { host } = options;
  const maintenanceWorker = options.installedMaintenanceWorkers;
  const installedWorker = options.installedObserverWorkers && Object.freeze({ runInstalledObserver: options.installedObserverWorkers.runInstalledObserver.bind(options.installedObserverWorkers) });
  const reflectorWorker = options.installedReflectorWorkers && Object.freeze({ runInstalledReflector: options.installedReflectorWorkers.runInstalledReflector.bind(options.installedReflectorWorkers) });
  const controller = new AbortController(), invalidators = new Set<() => void>(), boundaries = new Set<PolicyBoundary>();
  const pending = new Set<Promise<unknown>>();
  let closed = false;
  function close() {
    if (closed) return;
    closed = true; controller.abort();
    for (const invalidate of invalidators) invalidate();
    for (const boundary of boundaries) boundary.dispose();
    host.signal.removeEventListener("abort", close);
  }
  const actorCurrent = options.assertActorInvocationCurrent, projectionCurrent = options.assertProjectionInvocationCurrent;
  const projectionNote = projectionCurrent ? options.noteProjectionFailure : undefined;
  const foregroundCurrent = actorCurrent ?? projectionCurrent;
  function live() {
    if (closed || host.signal.aborted) { close(); refuse(); }
    try { foregroundCurrent?.(); } catch { close(); refuse(); }
  }
  function supervise<T>(operation: () => Promise<T>): Promise<T> {
    live();
    const result = operation(); pending.add(result);
    void result.then(() => pending.delete(result), () => pending.delete(result));
    return result;
  }
  async function dispose() { close(); await Promise.allSettled([...pending]); }
  host.signal.addEventListener("abort", close, { once: true });
  const env = createSourceEnvironment({ ...options, assertLive: live });
  const embed = createEmbeddingTransport(host, active.agentId, () => env.configured(), options.embeddingDependencies);
  try {
    env.configured();
    const sdk = await options.loadSdk(); live();
    const agentId = env.canonical(sdk, active.sessionKey, active.agentId);
    const cfg = env.configured(), storePath = env.configuredStore(cfg, agentId);
    const latest = await host.getSessionEntryAsync({ agentId, storePath, sessionKey: active.sessionKey, readConsistency: "latest" });
    env.configured(); live();
    if (!latest || own(latest, "sessionId") !== active.sessionId) return refuse();
    // Explicit standalone recovery grants these existing metadata reads only.
    const root = await existingPath(host.resolveStateDir()); env.configured(); live();
    const boundStore = await readBoundStore(root, agentId); env.configured(); live();
    if (!boundStore) { close(); return { status: "no_existing_memory" }; }
    const placement = await env.placement(sdk, agentId, boundStore); live();
    // The exact configured logical locator need not exist. Physical binding
    // association above and storage identity validation below remain mandatory.
    if (placement.stateRoot !== root || (active.storePath !== undefined && active.storePath !== storePath
      && await env.associated(sdk, agentId, storePath, active.storePath) !== placement.nativeStoreId)) return refuse();
    const identity = await readStorageIdentity(placement); env.configured(); live();
    if (!identity) { close(); return { status: "no_existing_memory" }; }
    const locator: Readonly<NativeSessionLocator> = Object.freeze({ hostNamespace: identity.hostNamespace, agentId,
      nativeStoreId: identity.nativeStoreId, sessionKey: active.sessionKey, sessionId: active.sessionId });
    const store = await options.loadStore(); live();
    const catalog = new Map<string, Readonly<RuntimeScope>>();
    // Ongoing authority is the owned archive, not a fictional current native generation.
    async function current() {
      try {
        live(); env.configured();
        const p = await env.placement(sdk, agentId, identity!.nativeStoreId);
        live(); env.configured();
        if (p.stateRoot !== identity!.stateRoot || p.nativeStoreId !== identity!.nativeStoreId) return refuse();
        if (foregroundCurrent) {
          const configured = env.configured(), configuredStore = env.configuredStore(configured, agentId);
          const latest = await host.getSessionEntryAsync({ agentId, storePath: configuredStore, sessionKey: active.sessionKey, readConsistency: "latest" });
          env.configured(); live();
          if (!latest || own(latest, "sessionId") !== active.sessionId) return refuse();
        }
        await assertStorageIdentity(identity!); env.configured(); live();
      } catch { close(); return refuse(); }
    }
    async function checkpoint(scope: RuntimeScope): Promise<Readonly<ProcessingCheckpoint>> {
      await current(); live();
      const reply = await store.readCheckpoint({ databasePath: identity!.databasePath, scope });
      await current(); live();
      if (reply.status !== "ok") { noteProjection(projectionNote, "WINDOW", projectionReplyReason(reply)); if (reply.code === "RETIRED_SCOPE") close(); return refuse(); }
      return Object.freeze({ ...reply.result });
    }
    async function discoverScopes() {
      await current(); live();
      const reply = await store.discoverScopes({ databasePath: identity!.databasePath, locator, maxScopes: 64, maxBytes: 1024 * 1024 });
      await current(); live();
      if (reply.status !== "ok") { if (reply.code === "RETIRED_SCOPE") close(); return refuse(); }
      if (reply.result.status === "not_found") return Object.freeze([]);
      const scopes = reply.result.scopes.map(item => Object.freeze(runtimeScope(item.scope)));
      if (new Set([...catalog.keys(), ...scopes.map(s => JSON.stringify(s))]).size > 64) return refuse();
      for (const scope of scopes) catalog.set(JSON.stringify(scope), scope);
      return Object.freeze(scopes);
    }
    function scopeAccess(value: RuntimeScope, inspectionOnly = false): SessionScopeAccess | ProjectionScopeAccess | SessionInspectionAccess {
      live();
      const captured = Object.freeze(runtimeScope(value)), key = JSON.stringify(captured), scope = catalog.get(key);
      if (!scope) return refuse();
      const bound = Object.freeze(policyScope(recorderScope({ ...scope, nativeGeneration: scope.nativeGeneration ?? undefined }, false)));
      function makeBoundary(mode: "inspection" | "source_access" | "record_access" | "stage" | "record_read" | "source_read" | "recall" | "embedding" | "index_metadata" | "index_commit" | "index_rank" | "projection" | "projection_commit" | "projection_readback" | "historical_source" | "historical_record" | "historical_stage", manifest?: InputManifest, embedding?: EmbeddingGuardRequest,
        projection?: { readonly digest?: string; check(): Promise<void> }, historical?: () => Promise<void>): PolicyBoundary {
        live();
        if (boundaries.size >= 64) return refuse();
        const context: PolicyContext = Object.freeze({ scope: bound, policyRevision: env.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
        async function authorized() { await checkpoint(scope!); if (mode === "projection" || mode === "projection_commit") await projection!.check(); if (historical) await historical(); live(); }
        const hostPolicy: PolicyHost = {
          apiVersion: 3,
          async resolvePolicyContext() { await authorized(); return context; },
          async authorizeAccess(binding) {
            await authorized();
            const r = binding.request;
            const allowed = mode === "inspection" ? !!actorCurrent && r.action === "record_access" && r.manifest.length === 0 && !("proposed" in r)
              : r.action === "storage_resolution" ? (mode === "stage" || mode === "historical_stage") && r.manifest.length === 0
              : mode === "index_metadata" || mode === "index_commit" || mode === "index_rank"
                ? !actorCurrent && r.action === (mode === "index_metadata" ? "record_access" : mode === "index_commit" ? "commit" : "search_rank")
                  && !!manifest?.length && same(r.manifest, manifest) && !("proposed" in r)
              : mode === "projection_commit" || mode === "projection_readback" ? !!projectionCurrent
                && r.action === (mode === "projection_commit" ? "commit" : "record_access") && same(r.manifest, manifest) && !("proposed" in r)
              : mode === "embedding" ? !actorCurrent && r.action === "embedding_request" && same(r, embedding)
                : mode === "projection" ? !!projectionCurrent && ["projection", "classification_admission"].includes(r.action)
                  && same(r.manifest, manifest) && "proposed" in r && same(r.proposed, { kind: "not_configured" })
                  && (r.action === "classification_admission" || ("contentDigest" in r && r.contentDigest === projection!.digest))
                : mode === "historical_source" || mode === "historical_record" ? !foregroundCurrent && !!manifest?.length
                  && r.action === (mode === "historical_source" ? "source_access" : "record_access") && same(r.manifest, manifest) && !("proposed" in r)
                : mode === "historical_stage" ? !foregroundCurrent && !!manifest?.length
                  && ["model_request", "classification_admission", "commit"].includes(r.action) && same(r.manifest, manifest)
                : mode === "stage" ? ["model_request", "classification_admission", "commit"].includes(r.action) && same(r.manifest, manifest)
                : mode === "recall" ? ["recall", "classification_admission"].includes(r.action) && same(r.manifest, manifest)
                  : mode === "record_read" || mode === "source_read"
                    ? r.action === (mode === "record_read" ? "record_access" : "source_access") && same(r.manifest, manifest) && !("proposed" in r)
                    : r.action === mode && r.manifest.length === 0 && !("proposed" in r);
            live(); return { status: allowed ? "allowed" : "denied" };
          },
          async attachExposure(binding) {
            await authorized();
            const allowed = same(binding.manifest, manifest) && (mode === "recall" && binding.use === "recall"
              || mode === "projection" && !!projectionCurrent && binding.use === "projection" && binding.contentDigest === projection!.digest
                && same(binding.proposed, { kind: "not_configured" }) && same(binding.admitted, { kind: "not_configured" }));
            return allowed ? { status: "allowed", value: binding } : { status: "denied" };
          },
          async resolveStorage() { await authorized(); return mode === "stage" || mode === "historical_stage"
            ? { status: "allowed", value: { context, mode: "local_database", databasePath: identity!.databasePath } } : { status: "denied" }; },
          subscribeInvalidation(_scope, invalidate) { invalidators.add(invalidate); return () => { invalidators.delete(invalidate); }; },
        };
        const made = createPolicyBoundary(bound, hostPolicy);
        if (made.status !== "allowed") return refuse();
        const inner = made.value;
        // Supervise whole guards, including already-issued effects, without serializing them.
        const wrapped: PolicyBoundary = {
          guard: (request, effect) => supervise(() => inner.guard(request, async access => { live(); return effect(access); })),
          admitClassification: request => supervise(() => inner.admitClassification(request)),
          expose: (request, consumer) => supervise(() => inner.expose(request, consumer)),
          resolveStorage: () => supervise(() => inner.resolveStorage()),
          dispose() { inner.dispose(); boundaries.delete(wrapped); },
        };
        Object.freeze(wrapped); boundaries.add(wrapped); return wrapped;
      }
      if (inspectionOnly) {
        if (!actorCurrent || projectionCurrent) return refuse();
        return Object.freeze({ readInspection: () => supervise(async () => {
          const boundary = makeBoundary("inspection");
          try {
            const result = await boundary.guard({ action: "record_access", manifest: [] }, async () => {
              await current(); live();
              const reply = await store.readInspection({ databasePath: identity!.databasePath, scope });
              if (reply.status !== "ok") { if (reply.code === "RETIRED_SCOPE") close(); return refuse(); }
              return inspection(reply.result, scope);
            });
            if (result.status !== "allowed") return refuse();
            await current(); live(); return result.value;
          } finally { boundary.dispose(); }
        }) });
      }
      async function prepare(stage: "observer"): Promise<ObserverInput | null>;
      async function prepare(stage: "reflector"): Promise<ReflectorInput | null>;
      async function prepare(stage: "observer" | "reflector"): Promise<ObserverInput | ReflectorInput | null> {
        const window = await checkpoint(scope!); live();
        const boundary = makeBoundary(stage === "observer" ? "source_access" : "record_access");
        try {
          const result = await boundary.guard({ action: stage === "observer" ? "source_access" : "record_access", manifest: [] }, async () => {
            await current(); live();
            return stage === "observer"
              ? store.prepareObserver({ databasePath: identity!.databasePath, scope: scope!, processingStart: window.start, maxBytes: 8 * 1024 * 1024 })
              : store.prepareReflector({ databasePath: identity!.databasePath, scope: scope!, processingStart: window.start, limit: 64, maxBytes: 2 * 1024 * 1024 });
          });
          if (result.status !== "allowed" || result.value.status !== "ok") return refuse();
          const input = result.value.result;
          live(); return input;
        } finally { boundary.dispose(); }
      }
      async function readOrientation(processingStart: string): Promise<readonly MemoryView[]> {
        // Accounting owns the retained window, complete inventory and separate
        // exact-header permissions. Reuse its bounded whole-record selection.
        const { input, orientation } = await prepareMemoryAccounting(processingStart);
        live();
        const bodies = new Map(input.bodies.map(body => [JSON.stringify(body.header), body.record]));
        return Object.freeze(orientation.selected.map(({ header }) => {
          const record = bodies.get(JSON.stringify(header));
          if (!record) return refuse();
          return Object.freeze({
            scope: bound, id: header.id, recordKind: header.kind, text: record.text, contentDigest: header.payloadDigest,
            sourceTime: record.metadata.sourceTime, eventTime: record.metadata.eventTime,
            importance: record.metadata.importance, classification: header.admittedClassification,
          });
        }));
      }
      // These permissions are deliberately distinct from stage/model/commit grants.
      async function protectedRead<T>(mode: "record_access" | "source_access" | "record_read" | "source_read", manifest: InputManifest, effect: () => Promise<T>): Promise<T> {
        const boundary = makeBoundary(mode, manifest);
        try {
          const result = await boundary.guard({ action: mode === "record_read" ? "record_access" : mode === "source_read" ? "source_access" : mode, manifest }, async () => {
            await current(); live(); return effect();
          });
          if (result.status !== "allowed") throw new Error(result.status === "denied" ? "OM_RECALL_DENIED" : "OM_SESSION_ACCESS_REFUSED");
          await current(); live(); return result.value;
        } finally { boundary.dispose(); }
      }
      function recordManifest(header: RecordHeader): InputManifest {
        return ownedManifest([{ kind: header.kind, id: header.id, scope: bound, contentDigest: header.payloadDigest, classification: header.admittedClassification }], bound);
      }
      function sourceManifest(header: CapturedSourceHeader): InputManifest {
        // Both the container (internally hydrated for integrity) and the selected
        // source need explicit standalone permission. Never inherit a child label.
        if (!same(runtimeScope(header.scope), scope)) return refuse();
        return ownedManifest([
          { kind: "read", id: header.target.advancementId, scope: bound, contentDigest: header.target.deliveredMessagesDigest.value, classification: { kind: "not_configured" } },
          { kind: "source", id: header.binding.source.entryId, scope: bound, contentDigest: header.binding.source.contentDigest, classification: { kind: "not_configured" } },
        ], bound);
      }
      function embeddingLive(signal?: AbortSignal) {
        live(); env.configured();
        if (actorCurrent || signal?.aborted) return refuse();
      }
      function embeddingConfig(signal?: AbortSignal) {
        embeddingLive(signal);
        const config = options.config.embeddings;
        return config;
      }
      async function embeddingOperation(run: () => Promise<EmbeddingResult>, signal?: AbortSignal): Promise<EmbeddingResult> {
        try {
          embeddingLive(signal);
          // Unsupported configured dimensions/endpoint refuse before protected reads.
          try { if (options.config.embeddings) embeddingConfiguration(options.config.embeddings); }
          catch { return embeddingUnavailable("invalid_input"); }
          return await supervise(run);
        } catch (error) { return embeddingUnavailable(signal?.aborted || controller.signal.aborted ? "cancelled"
          : error instanceof Error && error.message === "OM_EMBEDDING_INPUT_INVALID" ? "invalid_input" : "source_refused"); }
      }
      async function prepareDocument(header: RecordHeader, cut: string, signal?: AbortSignal): Promise<IndexDocument> {
        const manifest = recordManifest(header);
        const body = await protectedRead("record_read", manifest, () => {
          embeddingLive(signal);
          return store.readRecordBound({ databasePath: identity!.databasePath, scope: scope!, header, upperRevision: cut, maxBytes: INDEX_BYTES });
        });
        embeddingLive(signal);
        if (body.status !== "ok" || !body.result) return refuse();
        const verified = validateExactReply("read_record_bound", body.result, { header, upperRevision: cut, maxBytes: INDEX_BYTES }, scope!) as BoundRecord;
        let value: string;
        try { value = text(verified.record.text, EMBEDDING_LIMITS.documentBytes, false); }
        catch { throw new Error("OM_EMBEDDING_INPUT_INVALID"); }
        return Object.freeze({ header, manifest: manifest[0], text: value });
      }
      function queryPreparation(config: NonNullable<OmConfig["embeddings"]>, value: string) {
        const contentDigest = embeddingDigest("query", value);
        const manifest = ownedManifest([{ kind: "search", id: `query:${contentDigest}`, scope: bound, contentDigest, classification: { kind: "not_configured" } }], bound);
        return prepareEmbedding(config, manifest, [value], "query");
      }
      async function indexOperation<T extends IndexPageResult | HeaderSearchResult>(signal: AbortSignal | undefined,
        run: (config: NonNullable<OmConfig["embeddings"]>, check: () => void) => Promise<T>): Promise<T | IndexUnavailable> {
        try {
          embeddingLive(signal);
          if (!options.config.embeddings) return embeddingUnavailable("disabled");
          // Capture the configured profile/destination before any policy/storage await.
          const config = Object.freeze(structuredClone(options.config.embeddings));
          try { embeddingConfiguration(config); } catch { return embeddingUnavailable("invalid_input"); }
          const expected = embeddingConfiguration(config);
          function check() {
            embeddingLive(signal);
            if (!same(embeddingConfiguration(embeddingConfig(signal)!), expected)) return refuse();
          }
          return await supervise(() => run(config, check));
        } catch (error) {
          return embeddingUnavailable(signal?.aborted || controller.signal.aborted ? "cancelled"
            : error instanceof Error && error.message === "OM_EMBEDDING_INPUT_INVALID" ? "invalid_input" : "source_refused");
        }
      }
      async function indexGuard<T>(mode: "record_access" | "index_metadata" | "index_commit" | "index_rank", manifest: InputManifest,
        check: () => void, effect: () => Promise<T>): Promise<T> {
        const boundary = makeBoundary(mode, manifest);
        try {
          const action = mode === "index_commit" ? "commit" : mode === "index_rank" ? "search_rank" : "record_access";
          const result = await boundary.guard({ action, manifest }, async () => {
            await current(); check(); return effect();
          });
          check();
          if (result.status !== "allowed") return refuse();
          return result.value;
        } finally { boundary.dispose(); }
      }
      async function headerPage(after: RecordHeader | null, upperRevision: string | null, limit: number, check: () => void) {
        const args = { after, upperRevision, limit, maxBytes: INDEX_BYTES };
        captureVectorCommand("read_record_headers", args, scope!);
        return indexGuard("record_access", [], check, async () => {
          check();
          const reply = await store.readRecordHeaders({ databasePath: identity!.databasePath, scope: scope!, ...args });
          if (reply.status !== "ok") return refuse();
          return validateVectorReply("read_record_headers", reply.result, args, scope!) as RecordHeaderPage;
        });
      }
      function indexMemoryPage(input: IndexPageRequest): Promise<IndexPageResult> {
        let request: IndexPageRequest;
        try { request = ownIndexPage(input, scope!); } catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
        return indexOperation(request.signal, async (config, check) => {
          const space = indexSpace(config);
          const page = await headerPage(request.after, request.upperRevision, 16, check);
          const result = await indexHeaderPage(request, space, page, { check,
            async metadata(headers) {
              const manifest = ownedManifest(headers.flatMap(h => recordManifest(h)), bound);
              const args = { space, candidateHeaders: headers, upperRevision: null, maxBytes: INDEX_BYTES };
              captureVectorCommand("read_vector_metadata", args, scope!);
              return indexGuard("index_metadata", manifest, check, async () => {
                check();
                const reply = await store.readVectorMetadata({ databasePath: identity!.databasePath, scope: scope!, ...args });
                if (reply.status !== "ok") return refuse();
                return validateVectorReply("read_vector_metadata", reply.result, args, scope!) as VectorMetadataPage;
              });
            },
            document: (header, cut) => prepareDocument(header, cut, request.signal),
            prepare: batch => prepareEmbedding(config, ownedManifest(batch.map(d => d.manifest), bound), batch.map(d => d.text), "documents"),
            embed: prepared => embed(prepared, r => makeBoundary("embedding", r.manifest, r), controller.signal, request.signal),
            async put(batch, prepared, result) {
              const items = indexItems(batch, prepared, result, space), put = { space, items };
              captureVectorCommand("put_vectors", put, scope!);
              let issued = false;
              try {
                return await indexGuard("index_commit", prepared.request.manifest, check, async () => {
                  // Reprove retained success correspondence immediately before the owned write.
                  indexItems(batch, prepared, result, space); check(); issued = true;
                  const reply = await store.putVectors({ databasePath: identity!.databasePath, scope: scope!, ...put });
                  if (reply.status !== "ok") return refuse();
                  return validateVectorReply("put_vectors", reply.result, put, scope!) as VectorPutOutcome;
                });
              } catch (error) {
                if (issued) return Object.freeze({ status: "unavailable", code: "commit_unconfirmed" });
                throw error;
              }
            },
          });
          if (result.status !== "ok") return result;
          await current(); check(); return result;
        });
      }
      function searchMemoryHeaders(input: HeaderSearchRequest): Promise<HeaderSearchResult> {
        let request: HeaderSearchRequest;
        try { request = ownHeaderSearch(input); } catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
        return indexOperation(request.signal, async (config, check) => {
          const space = indexSpace(config);
          const result = await searchHeaderPages<RecordHeader>(request, space, { check,
            page: (after, cut, limit) => headerPage(after, cut, limit, check),
            prepare: () => queryPreparation(config, request.text),
            async authorizeEmpty(prepared) {
              // Even the no-HTTP empty-corpus path checks the owned query permission.
              const boundary = makeBoundary("embedding", prepared.request.manifest, prepared.request);
              try {
                const permission = await boundary.guard(prepared.request, async () => { await current(); check(); });
                if (permission.status !== "allowed") return refuse();
              } finally { boundary.dispose(); }
            },
            embed: prepared => embed(prepared, r => makeBoundary("embedding", r.manifest, r), controller.signal, request.signal),
            async rank(headers, cut, prepared, result) {
              const manifest = ownedManifest([...headers.flatMap(h => recordManifest(h)), ...prepared.request.manifest], bound);
              verifyIndexEmbedding(prepared, result, space);
              const args = { space, candidateHeaders: headers, upperRevision: cut, queryValues: result.vectors[0].values, limit: request.limit, maxBytes: INDEX_BYTES };
              captureVectorCommand("rank_vectors", args, scope!);
              return indexGuard("index_rank", manifest, check, async () => {
                verifyIndexEmbedding(prepared, result, space); check();
                const reply = await store.rankVectors({ databasePath: identity!.databasePath, scope: scope!, ...args });
                if (reply.status !== "ok") return refuse();
                return validateVectorReply("rank_vectors", reply.result, args, scope!) as VectorRanking;
              });
            },
          });
          if (result.status !== "ok") return result;
          await current(); check(); return result;
        });
      }
      async function activeMemorySnapshot(args: { processingStart: string }): Promise<RuntimeResult<ActiveMemorySnapshot>> {
        return protectedRead("record_access", [], async () => {
          try {
            const reply = await store.readActiveMemorySnapshot({ databasePath: identity!.databasePath, scope: scope!, ...args });
            if (reply.status !== "ok") { if (reply.code === "RETIRED_SCOPE") close(); return reply; }
            return { ...reply, result: validateMembershipReply("read_active_memory_snapshot", reply.result, args, scope!) as ActiveMemorySnapshot };
          } catch { return refuse(); }
        });
      }
      async function readActiveMemorySnapshot(processingStart: string): Promise<ActiveMemorySnapshot> {
        let args: { processingStart: string };
        try {
          if (actorCurrent) return refuse();
          args = captureMembershipCommand("read_active_memory_snapshot", plainData({ processingStart }, ["processingStart"]), scope!) as typeof args;
        } catch { return refuse(); }
        return supervise(async () => {
          const reply = await activeMemorySnapshot(args);
          if (reply.status !== "ok") return refuse();
          return reply.result;
        });
      }
      async function capturedMemoryInput(snapshot: ActiveMemorySnapshot): Promise<CapturedMemoryInput> {
        const bodies: BoundRecord[] = [];
        let charge: (body: BoundRecord) => void;
        try { charge = memoryInputBudget(snapshot); } catch { throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE"); }
        for (const { header } of snapshot.active) {
          const reply = await protectedRead("record_read", recordManifest(header), () =>
            store.readRecordBound({ databasePath: identity!.databasePath, scope: scope!, header, upperRevision: snapshot.cut, maxBytes: 2 * 1024 * 1024 }));
          live();
          if (reply.status !== "ok") { noteProjection(projectionNote, "SAVED_BODY", projectionReplyReason(reply)); if (reply.code === "RETIRED_SCOPE") close(); return refuse(); }
          if (!reply.result) { noteProjection(projectionNote, "SAVED_BODY"); return refuse(); }
          const body = validateExactReply("read_record_bound", reply.result,
            { header, upperRevision: snapshot.cut, maxBytes: 2 * 1024 * 1024 }, scope!) as BoundRecord;
          // Charge before retaining, and never issue the remaining reads on exhaustion.
          try { charge(body); } catch { throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE"); }
          bodies.push(body);
        }
        return Object.freeze({ snapshot, bodies: Object.freeze(bodies) });
      }
      async function prepareProjectionMemory(): Promise<ProtectedProjectionMemory> {
        const load = options.loadMemoryView;
        if (actorCurrent || typeof load !== "function") return refuse();
        return supervise(async () => {
          try {
            const view = await load.call(options);
            live();
            if (!view || typeof view.renderCurrentMemory !== "function") return refuse();
            const render = view.renderCurrentMemory.bind(view);
            const captured = await protectedRead("record_access", [], async (): Promise<RuntimeResult<ProjectionState>> => {
              const reply = await store.readProjectionState({ databasePath: identity!.databasePath, scope: scope! });
              if (reply.status !== "ok") { if (reply.code === "RETIRED_SCOPE") close(); return reply; }
              if (!same(runtimeScope(reply.scope), scope)) return refuse();
              // Revalidate and own the complete result before any further await.
              return { ...reply, result: projectionState(reply.result, scope!) };
            });
            live();
            if (captured.status !== "ok") {
              if (captured.code === "TOO_LARGE") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
              return refuse();
            }
            const state = captured.result, input = await capturedMemoryInput(state.snapshot);
            await current(); live();
            const rendering = await render(input);
            await current(); live();
            if (rendering.status !== "rendered") {
              if (rendering.code === "CANNOT_FIT") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
              return refuse();
            }
            return Object.freeze({ state, input, rendering: rendering.result });
          } catch (error) {
            if (error instanceof Error && error.message === "OM_MEMORY_ACCOUNTING_TOO_LARGE") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
            if (error instanceof Error && error.message === "OM_RECALL_DENIED") throw new Error("OM_RECALL_DENIED");
            return refuse();
          }
        });
      }
      async function prepareMemoryAccounting(processingStart: string): Promise<ProtectedMemoryAccounting> {
        let window: string;
        const load = options.loadMemoryView;
        try {
          if (actorCurrent || typeof load !== "function") return refuse();
          window = counter(processingStart, "9223372036854775807");
        } catch { return refuse(); }
        return supervise(async () => {
          try {
            live();
            const view = await load.call(options);
            live();
            if (!view || typeof view.renderCurrentMemory !== "function" || typeof view.selectMemoryOrientation !== "function") return refuse();
            const render = view.renderCurrentMemory.bind(view), select = view.selectMemoryOrientation.bind(view);
            await current(); live();
            // Exactly one owned snapshot. Reset/additions do not revoke or replace it.
            const captured = await activeMemorySnapshot({ processingStart: window });
            live();
            if (captured.status !== "ok") {
              if (captured.code === "TOO_LARGE") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
              return refuse();
            }
            const input = await capturedMemoryInput(captured.result);
            await current(); live();
            const rendering = await render(input);
            await current(); live();
            if (rendering.status !== "rendered") {
              if (rendering.code === "CANNOT_FIT") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
              return refuse();
            }
            const orientation = await select({ ...input, maxRecords: 64, maxTextBytes: 65536 });
            await current(); live();
            if (orientation.status !== "orientation") {
              if (orientation.code === "CANNOT_FIT") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
              return refuse();
            }
            return Object.freeze({ input, rendering: rendering.result, orientation: orientation.result });
          } catch (error) {
            if (error instanceof Error && error.message === "OM_MEMORY_ACCOUNTING_TOO_LARGE") throw new Error("OM_MEMORY_ACCOUNTING_TOO_LARGE");
            if (error instanceof Error && error.message === "OM_RECALL_DENIED") throw new Error("OM_RECALL_DENIED");
            return refuse();
          }
        });
      }
      const receiptSources = new WeakMap<object, AcceptedReceiptSource>();
      async function ownStoreRead<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
        const captured = captureRuntimeRequest(operation, args);
        const raw = new ProjectionJsonBudget().copy(await effect(), 4 * 1024 * 1024);
        const r = plainData(raw, ["wireVersion", "status", "scope", "result", "code"], ["scope", "result", "code"]);
        const reply = validateRuntimeReply(JSON.stringify(r.status === "ok" ? { ...r, operation } : r), captured);
        if (reply.status !== "ok" || !("result" in reply)) return refuse();
        return new ProjectionJsonBudget().copy(reply.result, 4 * 1024 * 1024) as T;
      }
      if (projectionCurrent) return createProjectionScopeAccess({
        scope, revision: env.revision, live, supervise, capturedMemoryInput, prepareProjectionMemory, noteFailure: projectionNote,
        legacyReplacement: !options.config.backfill.enabled,
        ...(options.config.backfill.enabled && options.loadOwnerMemoryRendering ? {
          async prepareOwnerContext() {
            // Capture the window and immutable examination metadata before the
            // complete owner cut. Later Observer work cannot widen this prefix
            // or renumber captures. Coverage grants removal only, not additive access.
            const covered = await checkpoint(scope);
            let receipts: AcceptedReceiptSource | undefined, replacementProof: BoundedReplacementProofNotAttempted | undefined;
            let expected: MemoryOwnerBinding | undefined;
            // Historical-only attachments have no accepted-delivery route. Empty
            // accepted coverage needs no removal proof, but still prepares the owner.
            if (covered.current !== covered.start) {
              const scoped = { databasePath: identity!.databasePath, scope };
              expected = await protectedRead("record_access", [], () => ownStoreRead("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)));
              // Installed accepted receipts use the original processing window.
              // Bind the count to that exact owner/window, not a legacy cursor or
              // lifetime capture count. Malformed/failed/denied reads still throw.
              if (covered.start !== "0" || expected.activeWindow !== "1") return refuse();
              const progressArgs = { ...scoped, expected };
              const progress = await protectedRead("record_access", [], () => ownStoreRead("read_installed_observer_progress", progressArgs, () => store.readInstalledObserverProgress(progressArgs)));
              if (BigInt(progress.revision) > 64n) {
                // No receipt enumeration or source I/O. The count proves only
                // that complete replacement proof exceeds this call's work cap.
                replacementProof = Object.freeze({ status: "bounded_proof_not_attempted", reason: "receipt_count_limit", acceptedExaminations: progress.revision });
              } else {
                const args = { ...scoped, expected, maxBytes: 1024 * 1024 };
                receipts = await protectedRead("record_access", [], () => ownStoreRead("read_accepted_receipts", args, () => store.readAcceptedReceipts(args)));
              }
            }
            const prepared = await prepareSessionOwnerContext({ scope, identity: identity!, store, revision: env.revision,
              live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
              loadRendering: options.loadOwnerMemoryRendering! });
            if (!prepared) return undefined;
            if (expected && (!same(prepared.identity.owner, expected.owner) || prepared.identity.window !== expected.activeWindow)) return refuse();
            const result = Object.freeze({ ...prepared, checkpoint: covered, ...(replacementProof ? { replacementProof } : {}) });
            if (receipts) receiptSources.set(result, receipts);
            return result;
          },
        } : {}),
        checkWindow: start => projectionGuard(projectionNote, "WINDOW", async () => {
          if ((await checkpoint(scope)).start !== start) return refuse();
        }),
        async prepareSource(memory, state, saved, check, selectedTurnCount) {
          let loaded: ProjectionSdk | undefined, fence: Error | undefined;
          try {
            const common = typeof memory === "object" && memory !== null ? receiptSources.get(memory) : undefined;
            const hooks = { memory, state, saved, scope, check, selectedTurnCount, noteFailure: projectionNote,
              async captures() {
                const request = { databasePath: identity!.databasePath, scope, afterRevision: state.checkpoint.start,
                  upperRevision: state.checkpoint.current, limit: 64, maxBytes: 1024 * 1024 };
                const captured = captureRuntimeRequest("page", request);
                return projectionGuard(projectionNote, "CAPTURE_PAGE", () => protectedRead("source_access", [], async () => {
                  const result = await store.page(request);
                  if (result.status !== "ok") noteProjection(projectionNote, "CAPTURE_PAGE", projectionReplyReason(result));
                  const raw = new ProjectionJsonBudget().copy(result, 4 * 1024 * 1024);
                  // Store facades omit operation. Own all fields before the guard rechecks authority.
                  const r = plainData(raw, ["wireVersion", "status", "scope", "result", "code"], ["scope", "result", "code"]);
                  const reply = validateRuntimeReply(JSON.stringify(r.status === "ok" ? { ...r, operation: "page" } : r), captured);
                  if (reply.status !== "ok" || !("result" in reply)) return refuse();
                  return new ProjectionJsonBudget().copy(reply.result, 4 * 1024 * 1024) as import("@efpiva/observational-memory/runtime-store").CapturePage;
                }));
              },
              async read<T>(cursor: string | undefined, maxMessages: number, ownResult: (raw: unknown) => T): Promise<T> {
                if (!loaded) {
                  const publicSubpath = "openclaw/plugin-sdk/context-engine-transcript-runtime";
                  const sdk: ProjectionSdk = await (options.loadProjectionSdk ? options.loadProjectionSdk() : import(publicSubpath));
                  live();
                  if (typeof sdk.readSessionTranscriptVisibleMessageDelta !== "function" || typeof sdk.SessionTranscriptReadFenceError !== "function") return refuse();
                  loaded = { readSessionTranscriptVisibleMessageDelta: sdk.readSessionTranscriptVisibleMessageDelta.bind(sdk),
                    SessionTranscriptReadFenceError: sdk.SessionTranscriptReadFenceError };
                }
                const reader = loaded;
                try {
                  return await protectedRead("source_access", [], async () => {
                    const configured = env.configured(), configuredStore = env.configuredStore(configured, agentId);
                    let raw: unknown;
                    try {
                      raw = await reader.readSessionTranscriptVisibleMessageDelta(Object.freeze({ agentId, sessionKey: active.sessionKey,
                        sessionId: active.sessionId, storePath: configuredStore, start: "reset-window", maxMessages, maxBytes: 1024 * 1024,
                        ...(cursor === undefined ? {} : { cursor }) }));
                    } catch (error) {
                      if (error instanceof reader.SessionTranscriptReadFenceError) fence = error;
                      throw error;
                    }
                    return ownResult(raw);
                  });
                } catch {
                  // PolicyBoundary intentionally sanitizes effect failures. Preserve ONLY this actual reader exception.
                  if (fence !== undefined) throw fence;
                  return refuse();
                }
              },
            };
            if (common) {
              if (saved || selectedTurnCount !== undefined) return refuse();
              return await prepareCommonProjectionSource({ memory, scope, source: common, check, read: hooks.read, noteFailure: projectionNote,
                async capture(receipt) {
                  const args = { databasePath: identity!.databasePath, scope, advancementId: receipt.target.advancementId };
                  const manifest = ownedManifest([
                    { kind: "read", id: receipt.target.advancementId, scope: bound, contentDigest: receipt.target.deliveredMessagesDigest.value, classification: { kind: "not_configured" } },
                    { kind: "read", id: "om-projection-receipt-container-v1", scope: bound, contentDigest: historyHash("om-projection-receipt-container-v1", receipt), classification: { kind: "not_configured" } },
                  ], bound);
                  const body = await protectedRead("source_read", manifest, () => ownStoreRead("read", args, () => store.read(args)));
                  if (!body.target) return refuse();
                  return body.target as CapturedTurn;
                },
              });
            }
            // Absence of common receipt proof never authorizes the legacy
            // arrival-page reader, including deliberately bounded-out calls.
            if (options.config.backfill.enabled) return refuse();
            return await prepareNativeProjectionSource(hooks);
          } catch (error) {
            if (fence !== undefined && error === fence) throw fence;
            throw new Error("OM_PROJECTION_UNAVAILABLE");
          }
        },
        readSelected: () => projectionGuard(projectionNote, "SELECTED_READ", () => protectedRead("record_access", [], async () => {
          const reply = await store.readSelectedProjection({ databasePath: identity!.databasePath, scope });
          if (reply.status !== "ok") noteProjection(projectionNote, "SELECTED_READ", projectionReplyReason(reply));
          return ownSelectedProjectionReply(reply, scope);
        })),
        manifest: saved => ownedManifest(saved.manifest.state.snapshot.active.flatMap(({ header }) => recordManifest(header)), bound, true),
        saveManifest: request => ownedManifest([
          ...request.state.snapshot.active.flatMap(({ header }) => recordManifest(header)),
          ...request.source.turns.map(turn => ({ kind: "source" as const, id: turn.advancementId, scope: bound,
            contentDigest: turn.deliveredMessagesDigest.value, classification: { kind: "not_configured" as const } })),
        ], bound),
        async commit(inventory, request, check, issued, receipt) {
          const manifest = ownedManifest(inventory, bound);
          const args = captureProjectionCommand("save_projection", { request }, scope);
          const boundary = makeBoundary("projection_commit", manifest, undefined, { check });
          try {
            const result = await boundary.guard({ action: "commit", manifest }, async () => {
              await current(); await check(); live();
              issued();
              const raw = await store.saveProjection({ databasePath: identity!.databasePath, scope, request });
              // Capture effect knowledge before the guard's post-effect authority checks.
              const r = plainData(raw, ["wireVersion", "status", "scope", "result"]);
              if (r.wireVersion !== RUNTIME_STORE_WIRE_VERSION || r.status !== "ok" || !same(runtimeScope(r.scope), scope)) return refuse();
              receipt(validateProjectionReply("save_projection", r.result, args, scope) as ProjectionSaveReceipt);
            });
            if (result.status !== "allowed") return refuse();
            await current(); await check(); live();
          } finally { boundary.dispose(); }
        },
        async readSaved(selectionId, expectedRequestDigest) {
          const args = captureProjectionCommand("read_saved_projection", { selectionId, expectedRequestDigest }, scope);
          const manifest = ownedManifest([], bound, true), boundary = makeBoundary("projection_readback", manifest);
          try {
            const result = await boundary.guard({ action: "record_access", manifest }, async () => {
              await current(); live();
              const raw = await store.readSavedProjection({ databasePath: identity!.databasePath, scope, selectionId, expectedRequestDigest });
              if (raw.status !== "ok") noteProjection(projectionNote, "SELECTED_READ", projectionReplyReason(raw));
              const r = plainData(raw, ["wireVersion", "status", "scope", "result"]);
              if (r.wireVersion !== RUNTIME_STORE_WIRE_VERSION || r.status !== "ok" || !same(runtimeScope(r.scope), scope)) return refuse();
              return validateProjectionReply("read_saved_projection", r.result, args, scope) as SavedProjection | null;
            });
            if (result.status !== "allowed") return refuse();
            await current(); live(); return result.value;
          } finally { boundary.dispose(); }
        },
        async render(input) {
          const view = await options.loadMemoryView?.(); live();
          if (!view || typeof view.renderCurrentMemory !== "function") return refuse();
          const result = await view.renderCurrentMemory(input); live();
          if (result.status !== "rendered") return refuse();
          return result.result;
        },
        async expose(manifest, digest, check, consumer) {
          const boundary = makeBoundary("projection", manifest, undefined, { digest, check });
          try {
            const result = await boundary.expose({ use: "projection", manifest, proposed: { kind: "not_configured" }, contentDigest: digest }, consumer);
            if (result.status !== "allowed") return refuse();
            return result.value;
          } finally { boundary.dispose(); }
        },
      });
      async function exposeRecall<T>(input: InputManifest, contentDigest: string, consumer: () => T): Promise<T> {
        const manifest = ownedManifest(input, bound), digest = id(contentDigest), boundary = makeBoundary("recall", manifest);
        return supervise(async () => {
          try {
            const result = await boundary.expose({ use: "recall", manifest, proposed: { kind: "not_configured" }, contentDigest: digest }, consumer);
            if (result.status !== "allowed") throw new Error("OM_RECALL_DENIED");
            await current(); live(); return result.value;
          } finally { boundary.dispose(); }
        });
      }
      return Object.freeze({ scope, indexMemoryPage, searchMemoryHeaders, readActiveMemorySnapshot, prepareMemoryAccounting, prepareProjectionMemory,
        ...(actorCurrent ? { ownerRecall: createActorOwnerRecall({ scope, databasePath: identity!.databasePath, store, live,
          protect: (mode, manifest, effect) => supervise(() => protectedRead(mode, ownedManifest(manifest, bound), effect)), expose: exposeRecall }) } : {}),
        forHistoricalImport(descriptor: HistoricalDescriptor) {
          if (foregroundCurrent) return refuse();
          return createHistoricalScopeAccess(descriptor, { scope, bound, databasePath: identity!.databasePath, store, live, current, supervise,
            manifest: value => ownedManifest(value, bound),
            boundary: (mode, manifest, check) => makeBoundary(mode, manifest, undefined, undefined, check) });
        },
        async readMemoryMemberships(request: { readonly processingStart: string; readonly cut: string; readonly headers: readonly RecordHeader[] }): Promise<readonly RecordMembership[]> {
          let args: { processingStart: string; cut: string; headers: readonly RecordHeader[] }, manifest: InputManifest;
          try {
            if (actorCurrent) return refuse();
            args = captureMembershipCommand("read_memberships", plainData(request, ["processingStart", "cut", "headers"]), scope) as typeof args;
            if (new Set(args.headers.map(h => h.id)).size !== args.headers.length) return refuse();
            manifest = args.headers.length ? ownedManifest(args.headers.flatMap(h => recordManifest(h)), bound) : Object.freeze([]);
          } catch { return refuse(); }
          return supervise(() => protectedRead(args.headers.length ? "record_read" : "record_access", manifest, async () => {
            try {
              const reply = await store.readMemberships({ databasePath: identity!.databasePath, scope, ...args });
              if (reply.status !== "ok") { if (reply.code === "RETIRED_SCOPE") close(); return refuse(); }
              return validateMembershipReply("read_memberships", reply.result, args, scope) as readonly RecordMembership[];
            } catch { return refuse(); }
          }));
        },
        embedRecords(request: { readonly recordIds: readonly string[]; readonly upperRevision: string | null; readonly signal?: AbortSignal }) {
          // Own IDs, cut and signal before any authority awaits, without retaining caller arrays.
          let ids: readonly string[], cut: string | null, signal: AbortSignal | undefined;
          try {
            const r = plainData(request, ["recordIds", "upperRevision", "signal"], ["signal"]);
            signal = r.signal as AbortSignal | undefined;
            if (signal !== undefined && !(signal instanceof AbortSignal)) return Promise.resolve(embeddingUnavailable("invalid_input"));
            ids = Object.freeze(embeddingArray(r.recordIds, EMBEDDING_LIMITS.documents).map(v => id(v)));
            if (new Set(ids).size !== ids.length) return Promise.resolve(embeddingUnavailable("invalid_input"));
            cut = r.upperRevision === null ? null : counter(r.upperRevision, "9223372036854775807");
          } catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
          return embeddingOperation(async () => {
            const config = embeddingConfig(signal);
            if (!config) return embeddingUnavailable("disabled");
            const inventory: InputManifest[number][] = [], texts: string[] = []; let bytes = 0;
            for (const recordId of ids) {
              embeddingLive(signal);
              const lookup = await protectedRead("record_access", [], () => { embeddingLive(signal); return store.readRecordHeader({ databasePath: identity!.databasePath, scope, recordId, upperRevision: cut, maxBytes: 1024 * 1024 }); });
              embeddingLive(signal);
              if (lookup.status !== "ok") return embeddingUnavailable("source_refused");
              const validated = validateExactReply("read_record_header", lookup.result, { recordId, upperRevision: cut, maxBytes: 1024 * 1024 }, scope) as RecordHeaderLookup;
              cut = validated.upperRevision;
              if (!validated.header) return embeddingUnavailable("source_refused");
              const document = await prepareDocument(validated.header, cut, signal);
              bytes += Buffer.byteLength(document.text);
              if (bytes > EMBEDDING_LIMITS.documentBytes) return embeddingUnavailable("invalid_input");
              inventory.push(document.manifest); texts.push(document.text);
            }
            embeddingLive(signal);
            const prepared = prepareEmbedding(config, ownedManifest(inventory, bound), texts, "documents");
            return embed(prepared, request => makeBoundary("embedding", request.manifest, request), controller.signal, signal);
          }, signal);
        },
        embedQuery(request: { readonly text: string; readonly signal?: AbortSignal }) {
          let value: string, signal: AbortSignal | undefined;
          try {
            const r = plainData(request, ["text", "signal"], ["signal"]);
            value = text(r.text, EMBEDDING_LIMITS.queryBytes, false); signal = r.signal as AbortSignal | undefined;
            if (signal !== undefined && !(signal instanceof AbortSignal)) return Promise.resolve(embeddingUnavailable("invalid_input"));
          } catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
          return embeddingOperation(async () => {
            const config = embeddingConfig(signal);
            if (!config) return embeddingUnavailable("disabled");
            const prepared = queryPreparation(config, value);
            return embed(prepared, request => makeBoundary("embedding", request.manifest, request), controller.signal, signal);
          }, signal);
        },
        readRecordHeader(recordId: string, upperRevision: string | null) {
          const record = id(recordId), cut = upperRevision === null ? null : counter(upperRevision, "9223372036854775807");
          return supervise(() => protectedRead("record_access", [], () => store.readRecordHeader({ databasePath: identity!.databasePath, scope, recordId: record, upperRevision: cut, maxBytes: 1024 * 1024 })));
        },
        readRecordBound(value: RecordHeader, upperRevision: string) {
          const header = recordHeader(value, scope), cut = counter(upperRevision, "9223372036854775807"), manifest = recordManifest(header);
          return supervise(() => protectedRead("record_read", manifest, () => store.readRecordBound({ databasePath: identity!.databasePath, scope, header, upperRevision: cut, maxBytes: 2 * 1024 * 1024 })));
        },
        readSourceHeader(sourceId: string, upperRevision: string | null) {
          const source = id(sourceId), cut = upperRevision === null ? null : counter(upperRevision, "9223372036854775807");
          return supervise(() => protectedRead("source_access", [], () => store.readSourceHeader({ databasePath: identity!.databasePath, scope, sourceId: source, upperRevision: cut, maxBytes: 128 * 1024 })));
        },
        readSourceBound(value: CapturedSourceHeader, upperRevision: string) {
          const header = capturedSourceHeader(value, scope), cut = counter(upperRevision, "9223372036854775807"), manifest = sourceManifest(header);
          return supervise(() => protectedRead("source_read", manifest, () => store.readSourceBound({ databasePath: identity!.databasePath, scope, header, upperRevision: cut, maxBytes: 8 * 1024 * 1024 })));
        },
        exposeRecall,
        readCheckpoint: () => supervise(() => checkpoint(scope)),
        prepareObserver: () => supervise(() => prepare("observer")),
        prepareReflector: () => supervise(() => prepare("reflector")),
        readOrientation: (processingStart: string) => supervise(() => readOrientation(processingStart)),
        createStagePolicy(manifest: InputManifest) {
          live(); const owned = ownedManifest(manifest, bound, true);
          return makeBoundary("stage", owned);
        },
      });
    }
    async function historyCurrent() {
      await current();
      const configured = env.configured(), logicalStore = env.configuredStore(configured, agentId);
      live();
      const latest = await host.getSessionEntryAsync({ agentId, storePath: logicalStore,
        sessionKey: active.sessionKey, readConsistency: "latest" });
      env.configured(); live();
      if (!latest || own(latest, "sessionId") !== active.sessionId) return refuse();
      const placement = await env.placement(sdk, agentId, identity!.nativeStoreId);
      env.configured(); live();
      if (env.configuredStore(env.configured(), agentId) !== logicalStore) return refuse();
      return Object.freeze({ storePath: logicalStore, placement });
    }
    function historyScope(value: RuntimeScope) {
      live(); env.configured();
      const captured = Object.freeze(runtimeScope(value)), scope = catalog.get(JSON.stringify(captured));
      if (!scope) return refuse();
      return scope;
    }
    function historySubscribe(invalidate: () => void) { invalidators.add(invalidate); return () => { invalidators.delete(invalidate); }; }
    const binding: SessionAccess = Object.freeze({ locator, identity, signal: controller.signal,
      discoverScopes: () => supervise(discoverScopes),
      ...(!foregroundCurrent ? {
        verifyInstalledExtraction(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => verifySessionInstalledExtraction({ scope, identity, store, revision: env.revision,
            historyEnabled: options.config.backfill.enabled, live() { live(); env.configured(); },
            current: historyCurrent, subscribe: historySubscribe }));
        },
        prepareInstalledAcceptedDelivery(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => prepareSessionAcceptedDelivery({ scope, identity, store, revision: env.revision,
            live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe }));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadOwnerMemoryRendering && options.loadInstalledMaintenanceCandidate && options.loadOwnerMaintenanceComparison && maintenanceWorker ? {
        publishInstalledMaintenance(value: RuntimeScope, recordKind: "observation" | "reflection") {
          const scope = historyScope(value);
          return supervise(() => runSessionInstalledMaintenancePublication({ scope, identity, store, revision: env.revision, config: options.config, host, signal: controller.signal,
            environment: options.environment, supervise, recordKind, live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
            loadRendering: options.loadOwnerMemoryRendering!, loadCandidate: options.loadInstalledMaintenanceCandidate!, loadComparison: options.loadOwnerMaintenanceComparison!,
            embeddingDependencies: options.embeddingDependencies }, maintenanceWorker));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadOwnerMemoryRendering && options.loadInstalledMaintenanceCandidate && maintenanceWorker ? {
        prepareInstalledMaintenanceExecution(value:RuntimeScope,recordKind:"observation"|"reflection") {
          const scope=historyScope(value);
          return supervise(()=>prepareSessionInstalledMaintenance({scope,identity,store,revision:env.revision,config:options.config,host,signal:controller.signal,
            environment:options.environment,supervise,recordKind,live(){live();env.configured();},current:historyCurrent,subscribe:historySubscribe,
            loadRendering:options.loadOwnerMemoryRendering!,loadCandidate:options.loadInstalledMaintenanceCandidate!,embeddingDependencies:options.embeddingDependencies}, maintenanceWorker));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadOwnerMemoryRendering ? {
        readOwnerMemoryPressure(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => readSessionOwnerPressure({ scope, identity, store, revision: env.revision,
            config: options.config, live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
            loadRendering: options.loadOwnerMemoryRendering! }));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadOwnerMemorySelection ? {
        prepareOwnerReflector(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => prepareSessionOwnerReflector({ scope, identity, store, revision: env.revision,
            live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe }));
        },
        prepareOwnerOrientation(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => prepareSessionOwnerOrientation({ scope, identity, store, revision: env.revision,
            live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
            loadSelection: options.loadOwnerMemorySelection! }));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadOwnerMemorySelection && options.loadInstalledReflectorCandidate && reflectorWorker ? {
        publishInstalledReflector(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => runSessionInstalledReflectorPublication({ scope, identity, store, revision: env.revision,
            config: options.config, host, signal: controller.signal, environment: options.environment, supervise,
            live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
            loadSelection: options.loadOwnerMemorySelection!, loadCandidate: options.loadInstalledReflectorCandidate! }, reflectorWorker));
        },
      } : {}),
      ...(!foregroundCurrent && options.config.backfill.enabled ? {
        intakeHistory(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => intakeSessionHistory({ scope, locator, identity, store, revision: env.revision,
            live() { live(); env.configured(); }, current: historyCurrent, subscribe: historySubscribe,
            loadModule: options.loadHistoryIntakeModule,
          }));
        },
      } : {}),
      ...(!foregroundCurrent && options.loadHistoricalObserverPreparation && options.loadOwnerMemorySelection && options.loadInstalledObserverCandidate ? {
        ...(installedWorker ? { publishInstalledObserver(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => runSessionInstalledObserverPublication({ scope, identity, store, revision: env.revision,
            config: options.config, host, signal: controller.signal, environment: options.environment, supervise,
            batchMaxTokens: options.config.observer.batchMaxTokens, live() { live(); env.configured(); },
            current: historyCurrent, subscribe: historySubscribe, loadPreparation: options.loadHistoricalObserverPreparation!,
            loadSelection: options.loadOwnerMemorySelection!, loadCandidate: options.loadInstalledObserverCandidate! }, installedWorker));
        } } : {}),
        prepareInstalledObserverExecution(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => prepareSessionInstalledObserver({ scope, identity, store, revision: env.revision,
            config: options.config, host, signal: controller.signal, environment: options.environment, supervise,
            batchMaxTokens: options.config.observer.batchMaxTokens, live() { live(); env.configured(); },
            current: historyCurrent, subscribe: historySubscribe, loadPreparation: options.loadHistoricalObserverPreparation!,
            loadSelection: options.loadOwnerMemorySelection!, loadCandidate: options.loadInstalledObserverCandidate! }));
        },
      } : {}),
      ...(!foregroundCurrent && options.config.backfill.enabled && options.loadHistoricalObserverPreparation ? {
        prepareHistoricalObserver(value: RuntimeScope) {
          const scope = historyScope(value);
          return supervise(() => prepareSessionHistoricalObserver({ scope, identity, store, revision: env.revision,
            batchMaxTokens: options.config.observer.batchMaxTokens, live() { live(); env.configured(); },
            current: historyCurrent, subscribe: historySubscribe, loadPreparation: options.loadHistoricalObserverPreparation! }));
        },
      } : {}),
      forScope(value: RuntimeScope) { if (projectionCurrent) return refuse(); return scopeAccess(value) as SessionScopeAccess; },
      forInspectionScope(value: RuntimeScope) { return scopeAccess(value, true) as SessionInspectionAccess; },
      ...(projectionCurrent ? { forProjectionScope: (value: RuntimeScope) => scopeAccess(value) as ProjectionScopeAccess } : {}), close, dispose });
    await current();
    return { status: "attached", binding };
  } catch { close(); return refuse(); }
}
