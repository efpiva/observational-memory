import type { AcceptedReceiptsRequest, AcceptedReceiptSource } from "./accepted-receipts-wire.ts";
import type { ReadOwnerRecordHeaderRequest, OwnerRecordLookup } from "./installed-stage-wire.ts";
import type { ReadTerminalSourceHeaderRequest, ReadTerminalSourceBoundRequest, TerminalSourceHeader, BoundTerminalSource } from "./terminal-source-wire.ts";
import { OWNER_VECTOR_OPERATIONS, ownerVectorRequestFields, captureOwnerVectorCommand, validateOwnerVectorReply } from "./owner-vector-wire.ts";
import type { OwnerVectorOperation, OwnerVectorReply, OwnerRecordHeadersRequest, OwnerRecordHeaderPage, OwnerVectorMetadataRequest, OwnerVectorMetadataPage, PutOwnerVectorsRequest, OwnerVectorPutOutcome, RankOwnerVectorsRequest, OwnerVectorRanking } from "./owner-vector-wire.ts";
import { OWNER_MAINTENANCE_OPERATIONS, ownerMaintenanceRequestFields, captureOwnerMaintenanceCommand, validateOwnerMaintenanceReply } from "./owner-maintenance-store-wire.ts";
import type { OwnerMaintenanceOperation, OwnerMaintenanceReply, ReadOwnerMembershipsRequest, BeginOwnerMaintenanceRequest, ReadOwnerMaintenanceAttemptRequest, FailOwnerMaintenanceRequest, PublishOwnerMaintenanceRequest, ReadOwnerMaintenanceBatchRequest, OwnerMaintenanceProgress, OwnerMaintenanceBatch } from "./owner-maintenance-store-wire.ts";
import type { OwnerMaintenanceAttempt, OwnerRecordMembership } from "./owner-maintenance-wire.ts";
import { parseOwnerReply } from "./owner-memory-wire.ts";
import type { ReadOwnerActiveMemorySnapshotRequest, OwnerActiveMemorySnapshot } from "./owner-memory-wire.ts";
import { isAbsolute } from "node:path";
import { INSTALLED_STAGE_OPERATIONS, installedStageRequestFields, captureInstalledStageCommand, validateInstalledStageReply } from "./installed-stage-wire.ts";
import type { InstalledStageOperation, InstalledStageReply, InstalledHistoricalProgressRequest, InstalledHistoricalDispositionsRequest, CommitInstalledHistoricalObserverRequest, CommitInstalledHistoricalObserverFragmentRequest, PrepareInstalledObserverRequest, CommitInstalledObserverRequest, PrepareOwnerReflectorRequest, CommitOwnerReflectorRequest, ReadOwnerRecordBoundRequest, InstalledHistoricalDisposition, InstalledObserverPreparation, InstalledObserverSelection, PrepareInstalledObserverBoundRequest, OwnerReflectorPage, OwnerReflectorProgress, OwnerReflectorCommitResult, BoundOwnerRecord } from "./installed-stage-wire.ts";
import { INSTALLED_OPERATIONS, installedRequestFields, captureInstalledCommand, validateInstalledReply } from "./installed-intake-wire.ts";
import type { InstalledOperation, InstalledReply, InstalledOwnerRequest, InstalledCaptureRequest, BindBackfillImportRequest, MemoryOwnerBinding, BackfillBoundary, BackfillImportBinding, BackfillImportOutcome, BackfillCaptureOutcome } from "./installed-intake-wire.ts";
import type { HistoricalFragmentPlan } from "./historical-fragment-wire.ts";
import type { HistoricalFragmentPlanRequest, CommitHistoricalObserverFragmentRequest } from "./historical-store-wire.ts";
import { HISTORICAL_OPERATIONS, captureHistoricalCommand, historicalRequestFields, validateHistoricalReply } from "./historical-store-wire.ts";
import type { HistoricalOperation, HistoricalReply, HistoricalDescriptorRequest, HistoricalStatusRequest, AppendHistoricalEntriesRequest, HistoricalEntriesRequest, HistoricalProgressRequest, PrepareHistoricalRequest, CommitHistoricalObserverRequest, CommitHistoricalReflectorRequest, HistoricalHeadersRequest, HistoricalBodyRequest, HistoricalDispositionsRequest, HistoricalEntriesBoundRequest, HistoricalSourceHeaderPage, HistoricalIntakeResult, HistoricalImportStatus, HistoricalEntryPage, HistoricalStageProgress, HistoricalObserverInput, HistoricalReflectorInput, HistoricalCommitResult, HistoricalHeaderPage, HistoricalRecord, HistoricalEntryDisposition } from "./historical-store-wire.ts";
import { inspection } from "./inspection-wire.ts";
import type { Inspection } from "./inspection-wire.ts";
import { PROJECTION_OPERATIONS, captureProjectionCommand, projectionRequestFields, validateProjectionReply } from "./projection-store-wire.ts";
import type { ProjectionOperation, ProjectionReply, SaveProjectionRequest, ReadSavedProjectionRequest, ProjectionSaveReceipt, SelectedProjection, SavedProjection } from "./projection-store-wire.ts";
import { snapshot as memorySnapshot, MEMBERSHIP_OPERATIONS, captureMembershipCommand, membershipRequestFields, validateMembershipReply } from "./membership-store-wire.ts";
import type { MembershipOperation, MembershipReply, ReadMembershipsRequest, RecordMembership, ActiveMemorySnapshotRequest, ActiveMemorySnapshot, BeginMaintenanceRequest, MaintenanceAttempt, MaintenanceProgressRequest, MaintenanceProgress, MaintenanceAttemptRequest, FailMaintenanceRequest, PublishMaintenanceRequest, MaintenanceBatch, MaintenanceBatchRequest } from "./membership-store-wire.ts";
import { VECTOR_OPERATIONS, captureVectorCommand, vectorRequestFields, validateVectorReply } from "./vector-index-wire.ts";
import type { VectorOperation, VectorReply, RecordHeadersRequest, RecordHeaderPage, VectorMetadataRequest, VectorMetadataPage, PutVectorsRequest, VectorPutOutcome, RankVectorsRequest, VectorRanking } from "./vector-index-wire.ts";
import { EXACT_SOURCE_OPERATIONS, captureSourceCommand, sourceRequestFields, validateSourceReply } from "./exact-source-wire.ts";
import type { ExactSourceOperation, ExactSourceReply, SourceHeaderRequest, SourceBoundRequest, CapturedSourceHeaderLookup, BoundCapturedSource } from "./exact-source-wire.ts";
import { EXACT_RECORD_OPERATIONS, captureExactCommand, exactRequestFields, validateExactReply } from "./exact-record-wire.ts";
import type { ExactRecordOperation, ExactRecordReply, RecordHeaderRequest, RecordBoundRequest, RecordHeaderLookup, BoundRecord } from "./exact-record-wire.ts";
import { stageProgress, STAGE_OPERATIONS, captureStageCommand, stageRequestFields, validateStageReply } from "./stage-store-wire.ts";
import type { WindowMemoryRequest, WindowMemory, StageOperation, StageProgressRequest, PrepareObserverRequest, PrepareReflectorRequest, CommitObserverRequest, CommitReflectorRequest, SourceBindingRequest, RecordPositionRequest, StageProgress, ObserverInput, ReflectorInput, StageCommitResult, AcceptedSourceBinding, RecordPosition, StageReply } from "./stage-store-wire.ts";
import { admissionDescriptor, counter, id, optionalId, plainData, scopeKeys, text } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";

export { acceptedReceiptSource } from "./accepted-receipts-wire.ts";
export { backfillBoundary, memoryOwner, memoryOwnerBinding } from "./installed-intake-wire.ts";
export { ownerHeader } from "./installed-stage-wire.ts";
/** Current outer runtime-store envelope, independent of operation-specific formats. */
export const RUNTIME_STORE_WIRE_VERSION = 3 as const;
/** Persistence identity only, not host policy authority. All nine fields required. */
export interface RuntimeScope {
  hostNamespace: string; persistenceDomain: string; agentId: string; nativeStoreId: string;
  sessionKey: string; sessionId: string; lineageId: string; nativeGeneration: string | null; pluginScopeEpoch: string;
}
export interface NativeSessionLocator { hostNamespace: string; agentId: string; nativeStoreId: string; sessionKey: string; sessionId: string }
export interface RetireLocatorRequest { databasePath: string; locator: NativeSessionLocator }
export interface ResetLocatorRequest extends RetireLocatorRequest {}
export interface ProcessingCheckpoint { start: string; current: string }
/** One committed protected metadata view. No selection, payloads or policy authority. */
export interface ProjectionState {
  readonly scope: RuntimeScope;
  readonly checkpoint: ProcessingCheckpoint;
  readonly observer: StageProgress;
  readonly reflector: StageProgress;
  readonly snapshot: ActiveMemorySnapshot;
}
export interface DiscoverScopesRequest extends RetireLocatorRequest { maxScopes: number; maxBytes: number }
export interface DiscoveredScope { scope: RuntimeScope; checkpoint: ProcessingCheckpoint }
export type ScopeDiscovery = { status: "not_found" } | { status: "found"; scopes: DiscoveredScope[] };
export type DiscoverScopesResult = { wireVersion: typeof RUNTIME_STORE_WIRE_VERSION; status: "ok"; locator: NativeSessionLocator; result: ScopeDiscovery } | RuntimeFailure;
export interface AcquireRequest extends RetireLocatorRequest { nativeGeneration: string | null }
export interface ScopedStoreRequest { databasePath: string; scope: RuntimeScope }
export interface CaptureRequest extends ScopedStoreRequest { target: AdmissionDescriptor; captureFormat: "delivered-messages-json-v1"; messagesJson: string }
export interface CaptureReadRequest extends ScopedStoreRequest { advancementId: string }
export interface CapturePageRequest extends ScopedStoreRequest { afterRevision: string; upperRevision: string | null; limit: number; maxBytes: number }
export interface CapturedTurn { recordedRevision: string; target: AdmissionDescriptor; captureFormat: "delivered-messages-json-v1"; messagesJson: string }
export interface CaptureSaved { advancementId: string; outcome: "committed" | "duplicate"; recordedRevision: string }
export interface CaptureRead { advancementId: string; revision: string; target: CapturedTurn | null }
export interface CapturePage { upperRevision: string; afterRevision: string; hasMore: boolean; targets: CapturedTurn[] }
export const RUNTIME_ERROR_CODES = ["INVALID_REQUEST", "INVALID_REPLY", "INCOMPATIBLE_WIRE", "UNSUPPORTED_SCHEMA", "UNRELATED_DATABASE", "SCOPE_NOT_FOUND", "RETIRED_SCOPE", "CAPTURE_CONFLICT", "STALE_PROGRESS", "INVALID_CURSOR", "BATCH_CONFLICT", "UNEXAMINED_OBSERVATION", "UNCHANGED_MAINTENANCE_TRIGGER", "MAINTENANCE_CONFLICT", "PROJECTION_CONFLICT", "READ_BINDING_MISMATCH", "VECTOR_BINDING_CONFLICT", "TOO_LARGE", "INVALID_STORED_DATA", "STORAGE_FAILURE", "NATIVE_FAILURE"] as const;
export type RuntimeErrorCode = typeof RUNTIME_ERROR_CODES[number];
export type RuntimeFailure = { wireVersion: typeof RUNTIME_STORE_WIRE_VERSION; status: "error"; code: RuntimeErrorCode };
export type RuntimeResult<T> = { wireVersion: typeof RUNTIME_STORE_WIRE_VERSION; status: "ok"; scope: RuntimeScope; result: T } | RuntimeFailure;
export type RetireLocatorResult = { wireVersion: typeof RUNTIME_STORE_WIRE_VERSION; status: "ok"; locator: NativeSessionLocator; outcome: "retired" | "already_retired" } | RuntimeFailure;
export type ResetLocatorResult = { wireVersion: typeof RUNTIME_STORE_WIRE_VERSION; status: "ok"; locator: NativeSessionLocator; outcome: "reset" | "not_found" } | RuntimeFailure;
export interface RuntimeStore {
  /** Complete bounded examination metadata before separately authorized bodies. */
  readAcceptedReceipts(input: AcceptedReceiptsRequest): Promise<RuntimeResult<AcceptedReceiptSource>>;
  /** Structural storage only. Caller owns pressure, policy and semantic acceptance. */
  readOwnerMemberships(input: ReadOwnerMembershipsRequest): Promise<RuntimeResult<readonly OwnerRecordMembership[]>>;
  beginOwnerMaintenance(input: BeginOwnerMaintenanceRequest): Promise<RuntimeResult<OwnerMaintenanceAttempt>>;
  readOwnerMaintenanceAttempt(input: ReadOwnerMaintenanceAttemptRequest): Promise<RuntimeResult<OwnerMaintenanceProgress | null>>;
  failOwnerMaintenance(input: FailOwnerMaintenanceRequest): Promise<RuntimeResult<OwnerMaintenanceProgress>>;
  publishOwnerMaintenance(input: PublishOwnerMaintenanceRequest): Promise<RuntimeResult<OwnerMaintenanceBatch>>;
  readOwnerMaintenanceBatch(input: ReadOwnerMaintenanceBatchRequest): Promise<RuntimeResult<OwnerMaintenanceBatch | null>>;
  /** Protected checkpoints only, never worker or policy authority. Historical
   * input uses progress + source headers, then separate authorized bound bodies. */
  readInstalledHistoricalObserverProgress(input: InstalledHistoricalProgressRequest): Promise<RuntimeResult<HistoricalStageProgress>>;
  readInstalledHistoricalDispositions(input: InstalledHistoricalDispositionsRequest): Promise<RuntimeResult<readonly InstalledHistoricalDisposition[]>>;
  commitInstalledHistoricalObserver(input: CommitInstalledHistoricalObserverRequest): Promise<RuntimeResult<HistoricalCommitResult>>;
  commitInstalledHistoricalObserverFragment(input: CommitInstalledHistoricalObserverFragmentRequest): Promise<RuntimeResult<HistoricalCommitResult>>;
  readInstalledObserverProgress(input: InstalledOwnerRequest): Promise<RuntimeResult<StageProgress>>;
  prepareInstalledObserver(input: PrepareInstalledObserverRequest): Promise<RuntimeResult<InstalledObserverPreparation>>;
  /** Metadata only. Holding this selection does not authorize hydration. */
  selectInstalledObserver(input: InstalledOwnerRequest): Promise<RuntimeResult<InstalledObserverSelection>>;
  /** Exact revalidation and hydration share one native read transaction. */
  prepareInstalledObserverBound(input: PrepareInstalledObserverBoundRequest): Promise<RuntimeResult<ObserverInput>>;
  commitInstalledObserver(input: CommitInstalledObserverRequest): Promise<RuntimeResult<StageCommitResult>>;
  readOwnerReflectorProgress(input: InstalledOwnerRequest): Promise<RuntimeResult<OwnerReflectorProgress>>;
  /** Metadata only. Authorize each exact header before the separate body read. */
  prepareOwnerReflector(input: PrepareOwnerReflectorRequest): Promise<RuntimeResult<OwnerReflectorPage>>;
  commitOwnerReflector(input: CommitOwnerReflectorRequest): Promise<RuntimeResult<OwnerReflectorCommitResult>>;
  /** Metadata only at the mandatory frozen cut. No owner-index scan or body read. */
  readOwnerRecordHeader(input: ReadOwnerRecordHeaderRequest): Promise<RuntimeResult<OwnerRecordLookup>>;
  /** Exact source scope and stored owner association, never authority or a graph cut. */
  readTerminalSourceHeader(input: ReadTerminalSourceHeaderRequest): Promise<RuntimeResult<TerminalSourceHeader | null>>;
  /** Separately authorize the complete container and selected evidence before calling. */
  readTerminalSourceBound(input: ReadTerminalSourceBoundRequest): Promise<RuntimeResult<BoundTerminalSource | null>>;
  readOwnerRecordBound(input: ReadOwnerRecordBoundRequest): Promise<RuntimeResult<BoundOwnerRecord | null>>;
  /** Complete metadata only. Selected retained window is not the active binding. */
  readOwnerActiveMemorySnapshot(input: ReadOwnerActiveMemorySnapshotRequest): Promise<RuntimeResult<OwnerActiveMemorySnapshot>>;
  readMemoryOwnerBinding(input: ScopedStoreRequest): Promise<RuntimeResult<MemoryOwnerBinding>>;
  captureTurnWithBackfill(input: InstalledCaptureRequest): Promise<RuntimeResult<BackfillCaptureOutcome>>;
  captureTurnInstalledLive(input: InstalledCaptureRequest): Promise<RuntimeResult<CaptureSaved>>;
  readBackfillBoundary(input: InstalledOwnerRequest): Promise<RuntimeResult<BackfillBoundary | null>>;
  bindBackfillImport(input: BindBackfillImportRequest): Promise<RuntimeResult<BackfillImportOutcome>>;
  readBackfillImport(input: InstalledOwnerRequest): Promise<RuntimeResult<BackfillImportBinding | null>>;
  /** Isolated historical persistence only. No implicit acquisition or source hydration. */
  readHistoricalFragmentPlan(input: HistoricalFragmentPlanRequest): Promise<RuntimeResult<HistoricalFragmentPlan | null>>;
  commitHistoricalObserverFragment(input: CommitHistoricalObserverFragmentRequest): Promise<RuntimeResult<HistoricalCommitResult>>;
  beginHistoricalImport(input: HistoricalDescriptorRequest): Promise<RuntimeResult<HistoricalIntakeResult>>;
  readHistoricalImportStatus(input: HistoricalStatusRequest): Promise<RuntimeResult<HistoricalImportStatus | null>>;
  appendHistoricalEntries(input: AppendHistoricalEntriesRequest): Promise<RuntimeResult<HistoricalIntakeResult>>;
  sealHistoricalImport(input: HistoricalDescriptorRequest): Promise<RuntimeResult<HistoricalIntakeResult>>;
  readSealedHistoricalEntries(input: HistoricalEntriesRequest): Promise<RuntimeResult<HistoricalEntryPage>>;
  /** Header possession is not authorization. Bound reads hydrate exactly the captured set. */
  readHistoricalSourceHeaders(input: HistoricalEntriesRequest): Promise<RuntimeResult<HistoricalSourceHeaderPage>>;
  readHistoricalEntriesBound(input: HistoricalEntriesBoundRequest): Promise<RuntimeResult<HistoricalEntryPage>>;
  readHistoricalStageProgress(input: HistoricalProgressRequest): Promise<RuntimeResult<HistoricalStageProgress>>;
  prepareHistoricalObserver(input: PrepareHistoricalRequest): Promise<RuntimeResult<HistoricalObserverInput | null>>;
  prepareHistoricalReflector(input: PrepareHistoricalRequest): Promise<RuntimeResult<HistoricalReflectorInput | null>>;
  commitHistoricalObserver(input: CommitHistoricalObserverRequest): Promise<RuntimeResult<HistoricalCommitResult>>;
  commitHistoricalReflector(input: CommitHistoricalReflectorRequest): Promise<RuntimeResult<HistoricalCommitResult>>;
  readHistoricalRecordHeaders(input: HistoricalHeadersRequest): Promise<RuntimeResult<HistoricalHeaderPage>>;
  readHistoricalRecordBody(input: HistoricalBodyRequest): Promise<RuntimeResult<HistoricalRecord>>;
  readHistoricalDispositions(input: HistoricalDispositionsRequest): Promise<RuntimeResult<readonly HistoricalEntryDisposition[]>>;
  readInspection(input: ScopedStoreRequest): Promise<RuntimeResult<Inspection>>;
  saveProjection(input: SaveProjectionRequest): Promise<RuntimeResult<ProjectionSaveReceipt>>;
  readSelectedProjection(input: ScopedStoreRequest): Promise<RuntimeResult<SelectedProjection>>;
  readSavedProjection(input: ReadSavedProjectionRequest): Promise<RuntimeResult<SavedProjection | null>>;
  /** Structural assertions only. Caller owns policy, full delivery and budget admission. */
  readMemberships(input: ReadMembershipsRequest): Promise<RuntimeResult<readonly RecordMembership[]>>;
  readActiveMemorySnapshot(input: ActiveMemorySnapshotRequest): Promise<RuntimeResult<ActiveMemorySnapshot>>;
  beginMaintenance(input: BeginMaintenanceRequest): Promise<RuntimeResult<MaintenanceAttempt>>;
  readMaintenanceProgress(input: MaintenanceProgressRequest): Promise<RuntimeResult<MaintenanceProgress | null>>;
  readMaintenanceAttempt(input: MaintenanceAttemptRequest): Promise<RuntimeResult<MaintenanceProgress | null>>;
  failMaintenance(input: FailMaintenanceRequest): Promise<RuntimeResult<MaintenanceProgress>>;
  publishMaintenance(input: PublishMaintenanceRequest): Promise<RuntimeResult<MaintenanceBatch>>;
  readMaintenanceBatch(input: MaintenanceBatchRequest): Promise<RuntimeResult<MaintenanceBatch | null>>;
  /** Owner-bound cache primitives only, not membership or policy authority. */
  readOwnerRecordHeaders(input: OwnerRecordHeadersRequest): Promise<RuntimeResult<OwnerRecordHeaderPage>>;
  readOwnerVectorMetadata(input: OwnerVectorMetadataRequest): Promise<RuntimeResult<OwnerVectorMetadataPage>>;
  putOwnerVectors(input: PutOwnerVectorsRequest): Promise<RuntimeResult<OwnerVectorPutOutcome>>;
  rankOwnerVectors(input: RankOwnerVectorsRequest): Promise<RuntimeResult<OwnerVectorRanking>>;
  /** Protected index primitives only. Callers authorize every operation/candidate. */
  readRecordHeaders(input: RecordHeadersRequest): Promise<RuntimeResult<RecordHeaderPage>>;
  readVectorMetadata(input: VectorMetadataRequest): Promise<RuntimeResult<VectorMetadataPage>>;
  putVectors(input: PutVectorsRequest): Promise<RuntimeResult<VectorPutOutcome>>;
  rankVectors(input: RankVectorsRequest): Promise<RuntimeResult<VectorRanking>>;
  readSourceHeader(input: SourceHeaderRequest): Promise<RuntimeResult<CapturedSourceHeaderLookup>>;
  readSourceBound(input: SourceBoundRequest): Promise<RuntimeResult<BoundCapturedSource | null>>;
  /** Protected exact reads only. Header possession is not authorization. */
  readRecordHeader(input: RecordHeaderRequest): Promise<RuntimeResult<RecordHeaderLookup>>;
  readRecordBound(input: RecordBoundRequest): Promise<RuntimeResult<BoundRecord | null>>;
  /** Protected exact-locator metadata only. Caller must authorize before invocation. */
  discoverScopes(input: DiscoverScopesRequest): Promise<DiscoverScopesResult>;
  readWindowMemory(input: WindowMemoryRequest): Promise<RuntimeResult<WindowMemory>>;
  readStageProgress(input: StageProgressRequest): Promise<RuntimeResult<StageProgress>>;
  prepareObserver(input: PrepareObserverRequest): Promise<RuntimeResult<ObserverInput | null>>;
  prepareReflector(input: PrepareReflectorRequest): Promise<RuntimeResult<ReflectorInput | null>>;
  commitObserver(input: CommitObserverRequest): Promise<RuntimeResult<StageCommitResult>>;
  commitReflector(input: CommitReflectorRequest): Promise<RuntimeResult<StageCommitResult>>;
  readSourceBinding(input: SourceBindingRequest): Promise<RuntimeResult<AcceptedSourceBinding | null>>;
  readRecordPosition(input: RecordPositionRequest): Promise<RuntimeResult<RecordPosition | null>>;
  resetLocator(input: ResetLocatorRequest): Promise<ResetLocatorResult>;
  readCheckpoint(input: ScopedStoreRequest): Promise<RuntimeResult<ProcessingCheckpoint>>;
  readProjectionState(input: ScopedStoreRequest): Promise<RuntimeResult<ProjectionState>>;
  acquire(input: AcquireRequest): Promise<RuntimeResult<null>>;
  retireLocator(input: RetireLocatorRequest): Promise<RetireLocatorResult>;
  capture(input: CaptureRequest): Promise<RuntimeResult<CaptureSaved>>;
  read(input: CaptureReadRequest): Promise<RuntimeResult<CaptureRead>>;
  page(input: CapturePageRequest): Promise<RuntimeResult<CapturePage>>;
  retire(input: ScopedStoreRequest): Promise<RuntimeResult<null>>;
}
export type Operation = OwnerVectorOperation | OwnerMaintenanceOperation | InstalledStageOperation | InstalledOperation | HistoricalOperation | ProjectionOperation | MembershipOperation | VectorOperation | ExactSourceOperation | ExactRecordOperation | StageOperation | "discover_scopes" | "acquire" | "capture" | "read" | "page" | "retire" | "retire_locator" | "reset_locator" | "read_checkpoint" | "read_projection_state" | "read_inspection";
const MAX_WIRE = 12 * 1024 * 1024;
const I64_MAX = "9223372036854775807";
const locatorKeys = ["hostNamespace", "agentId", "nativeStoreId", "sessionKey", "sessionId"] as const;
type Data = Record<string, unknown>;
function invalid(): never { throw new Error("INVALID_DATA"); }
export function scope(input: unknown): RuntimeScope {
  const s = plainData(input, scopeKeys);
  for (const key of scopeKeys) s[key] = key === "nativeGeneration" ? optionalId(s[key]) : id(s[key]);
  if (Buffer.byteLength(JSON.stringify(s)) > 16 * 1024) invalid();
  return { ...s } as unknown as RuntimeScope;
}
function nativeLocator(input: unknown): NativeSessionLocator {
  const locator = plainData(input, locatorKeys);
  for (const key of locatorKeys) locator[key] = id(locator[key]);
  return { ...locator } as unknown as NativeSessionLocator;
}
/** Exact serde field order also defines SQLite BINARY discovery ordering. */
export function coreScope(s: RuntimeScope) {
  return { host_namespace: s.hostNamespace, persistence_domain: s.persistenceDomain, agent_id: s.agentId, native_store_id: s.nativeStoreId, session_key: s.sessionKey, session_id: s.sessionId, lineage_id: s.lineageId, native_generation: s.nativeGeneration, plugin_scope_epoch: s.pluginScopeEpoch };
}
function coordinate(input: unknown): string { return counter(input, I64_MAX); }
function le(a: string, b: string): boolean { return BigInt(a) <= BigInt(b); }
function checkpoint(input: unknown): ProcessingCheckpoint {
  const p = plainData(input, ["start", "current"]);
  const start = coordinate(p.start), current = coordinate(p.current);
  if (!le(start, current)) invalid();
  return { start, current };
}
export function projectionState(input: unknown, expected: RuntimeScope): ProjectionState {
  const p = plainData(input, ["scope", "checkpoint", "observer", "reflector", "snapshot"]);
  const s = Object.freeze(scope(p.scope));
  for (const key of scopeKeys) if (s[key] !== expected[key]) invalid();
  const cp = Object.freeze(checkpoint(p.checkpoint)), snapshot = memorySnapshot(p.snapshot, s);
  const observer = stageProgress(p.observer, cp.start, "observer");
  const reflector = stageProgress(p.reflector, cp.start, "reflector");
  if (snapshot.processingStart !== cp.start || !le(cp.current, snapshot.cut)
      || observer.cursor.stage !== "observer" || observer.cursor.capturedRevision !== cp.current) invalid();
  for (const stage of [observer, reflector]) {
    if (!le(stage.revision, snapshot.cut)
        || (stage.lastResult !== null && !le(stage.lastResult.scopeRevision, snapshot.cut))
        || (stage.cursor.stage === "reflector" && stage.cursor.after !== null
          && !le(stage.cursor.after.revision, snapshot.cut))) invalid();
  }
  // Only reconstructed, bounded own data may reach serialization. This parser is
  // also used on caller-owned save input, not just JSON-parsed native replies.
  const result = Object.freeze({ scope: s, checkpoint: cp, observer, reflector, snapshot });
  if (Buffer.byteLength(JSON.stringify(result)) > 8 * 1024 * 1024) invalid();
  return result;
}
function bounded(input: unknown, max: number): number {
  if (typeof input !== "number" || !Number.isSafeInteger(input) || input < 1 || input > max) invalid(); return input;
}
export interface CapturedRequest { json: string; command: Data; operation: Operation }
/** Copies every field before invoking native work. No getters, proxies or toJSON. */
export function captureRuntimeRequest(operation: Operation, input: unknown): CapturedRequest {
  const isOwnerVector = OWNER_VECTOR_OPERATIONS.includes(operation as OwnerVectorOperation);
  const isOwnerMaintenance = OWNER_MAINTENANCE_OPERATIONS.includes(operation as OwnerMaintenanceOperation);
  const isInstalledStage = INSTALLED_STAGE_OPERATIONS.includes(operation as InstalledStageOperation);
  const isInstalled = INSTALLED_OPERATIONS.includes(operation as InstalledOperation);
  const isHistorical = HISTORICAL_OPERATIONS.includes(operation as HistoricalOperation);
  const isProjection = PROJECTION_OPERATIONS.includes(operation as ProjectionOperation);
  const isMembership = MEMBERSHIP_OPERATIONS.includes(operation as MembershipOperation);
  const isVector = VECTOR_OPERATIONS.includes(operation as VectorOperation);
  const isStage = STAGE_OPERATIONS.includes(operation as StageOperation);
  const isExact = EXACT_RECORD_OPERATIONS.includes(operation as ExactRecordOperation);
  const isSource = EXACT_SOURCE_OPERATIONS.includes(operation as ExactSourceOperation);
  const fields = isOwnerVector ? ["scope", ...ownerVectorRequestFields(operation as OwnerVectorOperation)] : isOwnerMaintenance ? ["scope", ...ownerMaintenanceRequestFields(operation as OwnerMaintenanceOperation)] : isInstalledStage ? ["scope", ...installedStageRequestFields(operation as InstalledStageOperation)] : isInstalled ? ["scope", ...installedRequestFields(operation as InstalledOperation)] : isHistorical ? ["scope", ...historicalRequestFields(operation as HistoricalOperation)] : isProjection ? ["scope", ...projectionRequestFields(operation as ProjectionOperation)] : isMembership ? ["scope", ...membershipRequestFields(operation as MembershipOperation)] : isVector ? ["scope", ...vectorRequestFields(operation as VectorOperation)] : isSource ? ["scope", ...sourceRequestFields(operation as ExactSourceOperation)] : isExact ? ["scope", ...exactRequestFields(operation as ExactRecordOperation)] : isStage ? ["scope", ...stageRequestFields(operation as StageOperation)] : operation === "discover_scopes" ? ["locator", "maxScopes", "maxBytes"] : (operation === "retire_locator" || operation === "reset_locator") ? ["locator"] : operation === "acquire" ? ["locator", "nativeGeneration"] : ["scope", ...(operation === "capture" ? ["target", "captureFormat", "messagesJson"] : operation === "read" ? ["advancementId"] : operation === "page" ? ["afterRevision", "upperRevision", "limit", "maxBytes"] : [])];
  const r = plainData(input, ["databasePath", ...fields]);
  const databasePath = text(r.databasePath, 4096);
  if (!isAbsolute(databasePath) || databasePath.includes("\0")) invalid();
  const command: Data = Object.assign(Object.create(null), { operation });
  if (operation === "acquire" || operation === "retire_locator" || operation === "reset_locator" || operation === "discover_scopes") {
    command.locator = nativeLocator(r.locator);
    if (operation === "acquire") command.nativeGeneration = optionalId(r.nativeGeneration);
    if (operation === "discover_scopes") {
      command.maxScopes = bounded(r.maxScopes, 64); command.maxBytes = bounded(r.maxBytes, 1024 * 1024);
    }
  } else {
    const s = scope(r.scope); command.scope = s;
    if (isOwnerVector) Object.assign(command, captureOwnerVectorCommand(operation as OwnerVectorOperation, r, s));
    else if (isOwnerMaintenance) Object.assign(command, captureOwnerMaintenanceCommand(operation as OwnerMaintenanceOperation, r, s));
    else if (isInstalledStage) Object.assign(command, captureInstalledStageCommand(operation as InstalledStageOperation, r, s));
    else if (isInstalled) Object.assign(command, captureInstalledCommand(operation as InstalledOperation, r, s));
    else if (isHistorical) Object.assign(command, captureHistoricalCommand(operation as HistoricalOperation, r, s));
    else if (isProjection) Object.assign(command, captureProjectionCommand(operation as ProjectionOperation, r, s));
    else if (isMembership) Object.assign(command, captureMembershipCommand(operation as MembershipOperation, r, s));
    else if (isVector) Object.assign(command, captureVectorCommand(operation as VectorOperation, r, s));
    else if (isSource) Object.assign(command, captureSourceCommand(operation as ExactSourceOperation, r, s));
    else if (isExact) Object.assign(command, captureExactCommand(operation as ExactRecordOperation, r, s));
    else if (isStage) Object.assign(command, captureStageCommand(operation as StageOperation, r, s));
    else if (operation === "capture") {
      command.target = admissionDescriptor(r.target, s as unknown as Data);
      if (Buffer.byteLength(JSON.stringify(command.target)) > 32 * 1024) invalid();
      if (r.captureFormat !== "delivered-messages-json-v1") invalid();
      command.captureFormat = r.captureFormat;
      // Opaque exact bytes. JSON validation and digest verification occur in Rust.
      command.messagesJson = text(r.messagesJson, 4 * 1024 * 1024);
    } else if (operation === "read") command.advancementId = id(r.advancementId);
    else if (operation === "page") {
      command.afterRevision = coordinate(r.afterRevision);
      command.upperRevision = r.upperRevision === null ? null : coordinate(r.upperRevision);
      if (command.upperRevision !== null && !le(command.afterRevision as string, command.upperRevision as string)) invalid();
      command.limit = bounded(r.limit, 64); command.maxBytes = bounded(r.maxBytes, 8 * 1024 * 1024);
    }
  }
  const json = JSON.stringify({ wireVersion: RUNTIME_STORE_WIRE_VERSION, databasePath, command });
  if (Buffer.byteLength(json) > MAX_WIRE) invalid();
  return { json, command, operation };
}
function captured(input: unknown, s: RuntimeScope, revision: string, expectedId?: string): CapturedTurn {
  const r = plainData(input, ["recordedRevision", "target", "captureFormat", "messagesJson"]);
  const recordedRevision = counter(r.recordedRevision, I64_MAX, true);
  if (!le(recordedRevision, revision) || r.captureFormat !== "delivered-messages-json-v1") invalid();
  const target = admissionDescriptor(r.target, s as unknown as Data, expectedId);
  if (Buffer.byteLength(JSON.stringify(target)) > 32 * 1024) invalid();
  return { recordedRevision, target, captureFormat: r.captureFormat, messagesJson: text(r.messagesJson, 4 * 1024 * 1024) };
}
export function runtimeFailure(code: RuntimeErrorCode): RuntimeFailure { return { wireVersion: RUNTIME_STORE_WIRE_VERSION, status: "error", code }; }
export function validateRuntimeReply(input: unknown, request: CapturedRequest): RuntimeResult<null | CaptureSaved | CaptureRead | CapturePage | ProcessingCheckpoint | ProjectionState | Inspection | OwnerVectorReply | OwnerMaintenanceReply | InstalledStageReply | InstalledReply | HistoricalReply | ProjectionReply | MembershipReply | StageReply | ExactRecordReply | ExactSourceReply | VectorReply> | RetireLocatorResult | ResetLocatorResult | DiscoverScopesResult {
  const encoded = text(input, MAX_WIRE);
  const parsed: unknown = (["read_owner_record_header", "read_terminal_source_header", "read_terminal_source_bound"].includes(request.operation) || request.operation === "read_owner_active_memory_snapshot" || OWNER_VECTOR_OPERATIONS.includes(request.operation as OwnerVectorOperation) || OWNER_MAINTENANCE_OPERATIONS.includes(request.operation as OwnerMaintenanceOperation)) ? parseOwnerReply(encoded) : JSON.parse(encoded);
  const p = plainData(parsed, ["wireVersion", "status", "operation", "scope", "result", "code", "locator", "outcome"], ["operation", "scope", "result", "code", "locator", "outcome"]);
  if (p.wireVersion !== RUNTIME_STORE_WIRE_VERSION) invalid();
  if (p.status === "error") {
    const e = plainData(parsed, ["wireVersion", "status", "code"]);
    if (!RUNTIME_ERROR_CODES.includes(e.code as RuntimeErrorCode) || e.code === "INVALID_REPLY") invalid();
    return runtimeFailure(e.code as RuntimeErrorCode);
  }
  if (request.operation === "discover_scopes") {
    const r = plainData(parsed, ["wireVersion", "status", "operation", "locator", "result"]);
    if (r.status !== "ok" || r.operation !== request.operation) invalid();
    const locator = nativeLocator(r.locator), expected = request.command.locator as NativeSessionLocator;
    for (const key of locatorKeys) if (locator[key] !== expected[key]) invalid();
    const v = plainData(r.result, ["status", "scopes"], ["scopes"]);
    if (v.status === "not_found") {
      plainData(r.result, ["status"]);
      return { wireVersion: RUNTIME_STORE_WIRE_VERSION, status: "ok", locator, result: { status: "not_found" } };
    }
    if (v.status !== "found" || !Array.isArray(v.scopes) || v.scopes.length === 0 || v.scopes.length > (request.command.maxScopes as number)) invalid();
    let previous: Buffer | undefined;
    const scopes: DiscoveredScope[] = v.scopes.map(item => {
      const entry = plainData(item, ["scope", "checkpoint"]), s = scope(entry.scope);
      for (const key of locatorKeys) if (s[key] !== locator[key]) invalid();
      const encoded = Buffer.from(JSON.stringify(coreScope(s)));
      if (previous && Buffer.compare(previous, encoded) >= 0) invalid();
      previous = encoded;
      const p = plainData(entry.checkpoint, ["start", "current"]);
      const start = coordinate(p.start), current = coordinate(p.current);
      if (!le(start, current)) invalid();
      return { scope: s, checkpoint: { start, current } };
    });
    // Same canonical core JSON byte budget, numeric checkpoints without Number conversion.
    const core = { status: "found", scopes: scopes.map(s => ({ scope: coreScope(s.scope), checkpoint: s.checkpoint })) };
    if (Buffer.byteLength(JSON.stringify(core)) - 4 * scopes.length > (request.command.maxBytes as number)) invalid();
    return { wireVersion: RUNTIME_STORE_WIRE_VERSION, status: "ok", locator, result: { status: "found", scopes } };
  }
  if (request.operation === "retire_locator" || request.operation === "reset_locator") {
    const r = plainData(parsed, ["wireVersion", "status", "operation", "locator", "outcome"]);
    if (r.status !== "ok" || r.operation !== request.operation) invalid();
    if (request.operation === "reset_locator") {
      if (r.outcome !== "reset" && r.outcome !== "not_found") invalid();
    } else if (r.outcome !== "retired" && r.outcome !== "already_retired") invalid();
    const locator = nativeLocator(r.locator);
    const expected = request.command.locator as NativeSessionLocator;
    for (const key of locatorKeys) if (locator[key] !== expected[key]) invalid();
    return { wireVersion: RUNTIME_STORE_WIRE_VERSION, status: "ok", locator, outcome: r.outcome } as RetireLocatorResult | ResetLocatorResult;
  }
  const r = plainData(parsed, ["wireVersion", "status", "operation", "scope", "result"]);
  if (r.status !== "ok" || r.operation !== request.operation) invalid();
  const s = scope(r.scope);
  const c = request.command;
  if (request.operation === "acquire") {
    const locator = c.locator as Data;
    for (const key of locatorKeys) if (s[key] !== locator[key]) invalid();
    if (s.nativeGeneration !== c.nativeGeneration) invalid();
  } else for (const key of scopeKeys) if (s[key] !== (c.scope as Data)[key]) invalid();
  const success = <T>(result: T): RuntimeResult<T> => ({ wireVersion: RUNTIME_STORE_WIRE_VERSION, status: "ok", scope: s, result });
  if (OWNER_VECTOR_OPERATIONS.includes(request.operation as OwnerVectorOperation)) return success(validateOwnerVectorReply(request.operation as OwnerVectorOperation, r.result, c, s));
  if (OWNER_MAINTENANCE_OPERATIONS.includes(request.operation as OwnerMaintenanceOperation)) return success(validateOwnerMaintenanceReply(request.operation as OwnerMaintenanceOperation, r.result, c, s));
  if (INSTALLED_STAGE_OPERATIONS.includes(request.operation as InstalledStageOperation)) return success(validateInstalledStageReply(request.operation as InstalledStageOperation, r.result, c, s));
  if (INSTALLED_OPERATIONS.includes(request.operation as InstalledOperation)) return success(validateInstalledReply(request.operation as InstalledOperation, r.result, c, s));
  if (HISTORICAL_OPERATIONS.includes(request.operation as HistoricalOperation)) return success(validateHistoricalReply(request.operation as HistoricalOperation, r.result, c, s));
  if (PROJECTION_OPERATIONS.includes(request.operation as ProjectionOperation)) return success(validateProjectionReply(request.operation as ProjectionOperation, r.result, c, s));
  if (MEMBERSHIP_OPERATIONS.includes(request.operation as MembershipOperation)) return success(validateMembershipReply(request.operation as MembershipOperation, r.result, c, s));
  if (VECTOR_OPERATIONS.includes(request.operation as VectorOperation)) return success(validateVectorReply(request.operation as VectorOperation, r.result, c, s));
  if (EXACT_SOURCE_OPERATIONS.includes(request.operation as ExactSourceOperation)) return success(validateSourceReply(request.operation as ExactSourceOperation, r.result, c, s));
  if (EXACT_RECORD_OPERATIONS.includes(request.operation as ExactRecordOperation)) return success(validateExactReply(request.operation as ExactRecordOperation, r.result, c, s));
  if (STAGE_OPERATIONS.includes(request.operation as StageOperation)) return success(validateStageReply(request.operation as StageOperation, r.result, c, s));
  switch (request.operation) {
    case "acquire": case "retire": if (r.result !== null) invalid(); return success(null);
    case "read_inspection": return success(inspection(r.result, s));
    case "read_checkpoint": return success(checkpoint(r.result));
    case "read_projection_state": return success(projectionState(r.result, s));
    case "capture": {
      const v = plainData(r.result, ["advancementId", "outcome", "recordedRevision"]);
      const t = c.target as AdmissionDescriptor;
      if (v.advancementId !== t.advancementId || (v.outcome !== "committed" && v.outcome !== "duplicate")) invalid();
      return success({ advancementId: t.advancementId, outcome: v.outcome, recordedRevision: counter(v.recordedRevision, I64_MAX, true) });
    }
    case "read": {
      const v = plainData(r.result, ["advancementId", "revision", "target"]);
      if (v.advancementId !== c.advancementId) invalid();
      const revision = coordinate(v.revision); const advancementId = id(v.advancementId);
      return success({ advancementId, revision, target: v.target === null ? null : captured(v.target, s, revision, advancementId) });
    }
    case "page": {
      const v = plainData(r.result, ["upperRevision", "afterRevision", "hasMore", "targets"]);
      const upperRevision = coordinate(v.upperRevision); const afterRevision = coordinate(v.afterRevision);
      if ((c.upperRevision !== null && upperRevision !== c.upperRevision) || !le(c.afterRevision as string, upperRevision) || typeof v.hasMore !== "boolean" || !Array.isArray(v.targets) || v.targets.length > (c.limit as number)) invalid();
      const targets = v.targets.map(t => captured(t, s, upperRevision));
      let previous = c.afterRevision as string;
      const ids = new Set<string>();
      for (const t of targets) { if (le(t.recordedRevision, previous) || ids.has(t.target.advancementId)) invalid(); previous = t.recordedRevision; ids.add(t.target.advancementId); }
      if (afterRevision !== previous || (v.hasMore && (targets.length === 0 || !le(afterRevision, upperRevision) || afterRevision === upperRevision))) invalid();
      // Match core's encoded-item accounting, not JS numeric conversion or scope revision.
      const bytes = targets.reduce((n, t) => n + coreEncodedBytes(t), 0);
      if (bytes > (c.maxBytes as number)) invalid();
      return success({ upperRevision, afterRevision, hasMore: v.hasMore, targets });
    }
  }
  invalid();
}
/** Core serde shape has snake_case names and numeric u64 values. Count without
 * converting a coordinate to Number, and without parsing opaque delivered JSON. */
function coreEncodedBytes(t: CapturedTurn): number {
  const a = (x: AdmissionDescriptor["terminal"]) => ({ agent_id: x.agentId, native_store_id: x.nativeStoreId, session_key: x.sessionKey, session_id: x.sessionId, native_generation: x.nativeGeneration, entry_id: x.entryId, sequence: x.sequence, effective_parent_id: x.effectiveParentId, message_position: x.messagePosition, idempotency_key: x.idempotencyKey });
  const d = t.target;
  const v = { recorded_revision: t.recordedRevision, target: { advancement_id: d.advancementId, owner: { engine_id: d.owner.engineId, plugin_id: d.owner.pluginId }, admission: { anchor: a(d.admission.anchor), logical_turn_id: d.admission.logicalTurnId, role: d.admission.role }, terminal: a(d.terminal), delivered_messages_digest: d.deliveredMessagesDigest }, capture_format: t.captureFormat, messages_json: t.messagesJson };
  let bytes = Buffer.byteLength(JSON.stringify(v)) - 2; // recorded_revision is numeric in Rust
  for (const x of [d.admission.anchor, d.terminal]) for (const value of [x.sequence, x.messagePosition]) if (value !== null) bytes -= 2;
  return bytes;
}
