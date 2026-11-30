import { captureRuntimeRequest, runtimeFailure, validateRuntimeReply } from "./runtime-store-wire.ts";
import { emitStoreDiagnostic, nativeStoreDiagnostic } from "./diagnostics.ts";
import type { DiagnosticSink, RuntimeCommand } from "./diagnostics.ts";
import type { CapturedRequest, Operation, RetireLocatorResult, ResetLocatorResult, DiscoverScopesResult, RuntimeResult, RuntimeStore } from "./runtime-store-wire.ts";
export type { DiscoverScopesRequest, DiscoverScopesResult, DiscoveredScope, ScopeDiscovery, RuntimeStore, ResetLocatorRequest, ResetLocatorResult, ProcessingCheckpoint, ProjectionState, RuntimeScope, NativeSessionLocator, AcquireRequest, RetireLocatorRequest, RetireLocatorResult, RuntimeFailure, ScopedStoreRequest, CaptureRequest, CaptureReadRequest, CapturePageRequest, CapturedTurn, CaptureSaved, CaptureRead, CapturePage, RuntimeResult, RuntimeErrorCode } from "./runtime-store-wire.ts";

export type * from "./accepted-receipts-wire.ts";
export type * from "./installed-intake-wire.ts";
export type * from "./owner-memory-wire.ts";
export type * from "./owner-maintenance-wire.ts";
export type * from "./owner-maintenance-store-wire.ts";
export type * from "./installed-stage-wire.ts";
export type * from "./terminal-source-wire.ts";
export type * from "./historical-store-wire.ts";
export type * from "./historical-fragment-wire.ts";
export type * from "./inspection-wire.ts";
export type * from "./projection-store-wire.ts";
export { projectionRequestDigest } from "./projection-store-wire.ts";
export type * from "./membership-store-wire.ts";
export { maintenanceProposalDigest } from "./membership-store-wire.ts";
export type * from "./stage-store-wire.ts";
export type * from "./vector-index-wire.ts";
export type * from "./owner-vector-wire.ts";
export type * from "./exact-record-wire.ts";
export type * from "./exact-source-wire.ts";
/** Protected persistence only. Callers must supply host authorization and must not
 * interpret a rejected/cancelled native result as proof that no write happened. */
export function createRuntimeStore(command: RuntimeCommand, diagnosticSink?: DiagnosticSink): RuntimeStore {
  function invoke(operation: "discover_scopes", input: unknown): Promise<DiscoverScopesResult>;
  function invoke(operation: "retire_locator", input: unknown): Promise<RetireLocatorResult>;
  function invoke(operation: "reset_locator", input: unknown): Promise<ResetLocatorResult>;
  function invoke<T>(operation: Exclude<Operation, "retire_locator" | "reset_locator" | "discover_scopes">, input: unknown): Promise<RuntimeResult<T>>;
  async function invoke(operation: Operation, input: unknown): Promise<RuntimeResult<unknown> | RetireLocatorResult | ResetLocatorResult | DiscoverScopesResult> {
    let request: CapturedRequest;
    try { request = captureRuntimeRequest(operation, input); }
    catch { return runtimeFailure("INVALID_REQUEST"); }
    let completed = false, observed = false;
    const diagnostic = (operation === "read_checkpoint" || operation === "capture" || operation === "acquire") && diagnosticSink ? (input: unknown) => {
      if (completed || observed) return;
      const event = nativeStoreDiagnostic(input);
      if (!event || event.operation !== operation) return;
      observed = true;
      emitStoreDiagnostic(diagnosticSink, event);
    } : undefined;
    let reply: unknown;
    try { reply = await (diagnostic ? command(request.json, diagnostic) : command(request.json)); }
    catch { return runtimeFailure("NATIVE_FAILURE"); }
    finally { completed = true; }
    try {
      const result = validateRuntimeReply(reply, request);
      if ((operation === "read_checkpoint" || operation === "capture" || operation === "acquire") && result.status === "error") {
        emitStoreDiagnostic(diagnosticSink, { version: 1, layer: "typescript", operation, site: "reply_refused", code: result.code });
      }
      return result;
    } catch { return runtimeFailure("INVALID_REPLY"); }
  }
  return {
    readAcceptedReceipts: input => invoke("read_accepted_receipts", input),
    readOwnerMemberships: input => invoke("read_owner_memberships", input),
    beginOwnerMaintenance: input => invoke("begin_owner_maintenance", input),
    readOwnerMaintenanceAttempt: input => invoke("read_owner_maintenance_attempt", input),
    failOwnerMaintenance: input => invoke("fail_owner_maintenance", input),
    publishOwnerMaintenance: input => invoke("publish_owner_maintenance", input),
    readOwnerMaintenanceBatch: input => invoke("read_owner_maintenance_batch", input),
    readInstalledHistoricalObserverProgress: input => invoke("read_installed_historical_observer_progress", input),
    readInstalledHistoricalDispositions: input => invoke("read_installed_historical_dispositions", input),
    commitInstalledHistoricalObserver: input => invoke("commit_installed_historical_observer", input),
    commitInstalledHistoricalObserverFragment: input => invoke("commit_installed_historical_observer_fragment", input),
    readInstalledObserverProgress: input => invoke("read_installed_observer_progress", input),
    prepareInstalledObserver: input => invoke("prepare_installed_observer", input),
    selectInstalledObserver: input => invoke("select_installed_observer", input),
    prepareInstalledObserverBound: input => invoke("prepare_installed_observer_bound", input),
    commitInstalledObserver: input => invoke("commit_installed_observer", input),
    readOwnerReflectorProgress: input => invoke("read_owner_reflector_progress", input),
    prepareOwnerReflector: input => invoke("prepare_owner_reflector", input),
    commitOwnerReflector: input => invoke("commit_owner_reflector", input),
    readOwnerRecordHeader: input => invoke("read_owner_record_header", input),
    readTerminalSourceHeader: input => invoke("read_terminal_source_header", input),
    readTerminalSourceBound: input => invoke("read_terminal_source_bound", input),
    readOwnerRecordBound: input => invoke("read_owner_record_bound", input),
    readOwnerActiveMemorySnapshot: input => invoke("read_owner_active_memory_snapshot", input),
    readMemoryOwnerBinding: input => invoke("read_memory_owner_binding", input),
    captureTurnWithBackfill: input => invoke("capture_turn_with_backfill", input),
    captureTurnInstalledLive: input => invoke("capture_turn_installed_live", input),
    readBackfillBoundary: input => invoke("read_backfill_boundary", input),
    bindBackfillImport: input => invoke("bind_backfill_import", input),
    readBackfillImport: input => invoke("read_backfill_import", input),
    readHistoricalFragmentPlan: input => invoke("read_historical_fragment_plan", input),
    commitHistoricalObserverFragment: input => invoke("commit_historical_observer_fragment", input),
    beginHistoricalImport: input => invoke("begin_historical_import", input),
    readHistoricalImportStatus: input => invoke("read_historical_import_status", input),
    appendHistoricalEntries: input => invoke("append_historical_entries", input),
    sealHistoricalImport: input => invoke("seal_historical_import", input),
    readSealedHistoricalEntries: input => invoke("read_sealed_historical_entries", input),
    readHistoricalSourceHeaders: input => invoke("read_historical_source_headers", input),
    readHistoricalEntriesBound: input => invoke("read_historical_entries_bound", input),
    readHistoricalStageProgress: input => invoke("read_historical_stage_progress", input),
    prepareHistoricalObserver: input => invoke("prepare_historical_observer", input),
    prepareHistoricalReflector: input => invoke("prepare_historical_reflector", input),
    commitHistoricalObserver: input => invoke("commit_historical_observer", input),
    commitHistoricalReflector: input => invoke("commit_historical_reflector", input),
    readHistoricalRecordHeaders: input => invoke("read_historical_record_headers", input),
    readHistoricalRecordBody: input => invoke("read_historical_record_body", input),
    readHistoricalDispositions: input => invoke("read_historical_dispositions", input),
    readInspection: input => invoke("read_inspection", input),
    saveProjection: input => invoke("save_projection", input),
    readSelectedProjection: input => invoke("read_selected_projection", input),
    readSavedProjection: input => invoke("read_saved_projection", input),
    readMemberships: input => invoke("read_memberships", input),
    readActiveMemorySnapshot: input => invoke("read_active_memory_snapshot", input),
    beginMaintenance: input => invoke("begin_maintenance", input),
    readMaintenanceProgress: input => invoke("read_maintenance_progress", input),
    readMaintenanceAttempt: input => invoke("read_maintenance_attempt", input),
    failMaintenance: input => invoke("fail_maintenance", input),
    publishMaintenance: input => invoke("publish_maintenance", input),
    readMaintenanceBatch: input => invoke("read_maintenance_batch", input),
    readOwnerRecordHeaders: input => invoke("read_owner_record_headers", input),
    readOwnerVectorMetadata: input => invoke("read_owner_vector_metadata", input),
    putOwnerVectors: input => invoke("put_owner_vectors", input),
    rankOwnerVectors: input => invoke("rank_owner_vectors", input),
    readRecordHeaders: input => invoke("read_record_headers", input),
    readVectorMetadata: input => invoke("read_vector_metadata", input),
    putVectors: input => invoke("put_vectors", input),
    rankVectors: input => invoke("rank_vectors", input),
    readSourceHeader: input => invoke("read_source_header", input),
    readSourceBound: input => invoke("read_source_bound", input),
    readRecordHeader: input => invoke("read_record_header", input),
    readRecordBound: input => invoke("read_record_bound", input),
    discoverScopes: input => invoke("discover_scopes", input),
    readWindowMemory: input => invoke("read_window_memory", input),
    readStageProgress: input => invoke("read_stage_progress", input),
    prepareObserver: input => invoke("prepare_observer", input),
    prepareReflector: input => invoke("prepare_reflector", input),
    commitObserver: input => invoke("commit_observer", input),
    commitReflector: input => invoke("commit_reflector", input),
    readSourceBinding: input => invoke("read_source_binding", input),
    readRecordPosition: input => invoke("read_record_position", input),
    acquire: input => invoke("acquire", input),
    resetLocator: input => invoke("reset_locator", input),
    readCheckpoint: input => invoke("read_checkpoint", input),
    readProjectionState: input => invoke("read_projection_state", input),
    retireLocator: input => invoke("retire_locator", input),
    capture: input => invoke("capture", input),
    read: input => invoke("read", input),
    page: input => invoke("page", input),
    retire: input => invoke("retire", input),
  };
}
