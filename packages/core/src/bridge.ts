import type { InstalledMaintenanceCandidateRequest, InstalledMaintenanceCandidateResult } from "./owner-maintenance-candidate.ts";
export type * from "./owner-maintenance-candidate.ts";
import { fileURLToPath } from "node:url";
import { planHistoricalFragments, renderHistoricalFragment } from "./historical-fragment.ts";
import type { PlanHistoricalFragmentsRequest, RenderHistoricalFragmentRequest, HistoricalFragmentResult, HistoricalFragmentPlan, HistoricalRenderedFragment } from "./historical-fragment.ts";
export type * from "./historical-fragment.ts";
import { currentNativeTarget } from "./native-platform.ts";
import { createRequire } from "node:module";
import { prepareMaintenanceCandidate } from "./maintenance-candidate.ts";
import type { MaintenanceCandidateRequest, MaintenanceCandidateResult } from "./maintenance-candidate.ts";
export type * from "./maintenance-candidate.ts";
import { compareProjectionCost } from "./projection-cost.ts";
import type { ProjectionCostInput, CompareProjectionCostResult } from "./projection-cost.ts";
export type * from "./projection-cost.ts";
import { compareOwnerMaintenance } from "./owner-maintenance-comparison.ts";
import type { OwnerMaintenanceComparisonInput, CompareOwnerMaintenanceResult } from "./owner-maintenance-comparison.ts";
export type * from "./owner-maintenance-comparison.ts";
import { compareMaintenance } from "./maintenance-comparison.ts";
import type { MaintenanceComparisonInput, CompareMaintenanceResult } from "./maintenance-comparison.ts";
export type * from "./maintenance-comparison.ts";
import { renderOwnerCurrentMemory, selectOwnerMemoryOrientation } from "./owner-memory-view.ts";
import type { CapturedOwnerMemoryInput, RenderOwnerCurrentMemoryResult, SelectOwnerMemoryOrientationResult } from "./owner-memory-view.ts";
export type * from "./owner-memory-view.ts";
import { renderCurrentMemory, selectMemoryOrientation } from "./memory-view.ts";
import type { CapturedMemoryInput, RenderCurrentMemoryResult, SelectMemoryOrientationResult } from "./memory-view.ts";
export type * from "./memory-view.ts";
import { createRuntimeStore } from "./runtime-store.ts";
import type { DiagnosticSink, RuntimeCommand } from "./diagnostics.ts";
import { createWorkCoordinator } from "./work-coordinator.ts";
import type { CreateWorkCoordinatorResult } from "./work-coordinator.ts";
export type { WorkCoordinator, WorkDispatch, WorkOutcome, WorkCode, WorkFailure, WorkDispatchResult, WorkRefreshResult, WorkAttemptsResult, CreateWorkCoordinatorResult } from "./work-coordinator.ts";
import type { RuntimeStore } from "./runtime-store.ts";
export type * from "./runtime-store.ts";
import { inspectJson } from "./source-json.ts";
import { prepareInstalledObserverCandidate, prepareStageCandidate } from "./stage-candidate.ts";
import type { InstalledObserverCandidateRequest, InstalledObserverCandidateResult, StageCandidateRequest, StageCandidateResult } from "./stage-candidate.ts";
export type { InstalledObserverCandidateRequest, InstalledObserverCandidateResult, OwnerOrientationBinding, StageCandidateRequest, StageCandidateResult, MemoryView, CandidateSource, CandidateInventory, StageTool, StageCode } from "./stage-candidate.ts";
import { prepareSourceFields } from "./source-prepare.ts";
import type { SourcePrepareRequest, SourcePrepareResult } from "./source-prepare.ts";
export type { SourceFields, SourcePrepareRequest, SourcePrepareResult, ExcludedPaths } from "./source-prepare.ts";
import type { JsonInspectRequest, JsonInspectResult } from "./source-json.ts";
import { prepareInstalledMaintenanceCandidate, prepareInstalledReflectorCandidate, createMaintenanceRecorder, createRecorder } from "./recording-bridge.ts";
import type { CreateMaintenanceRecorderResult, MaintenanceRecorderRequest } from "./maintenance-recording-wire.ts";
export type * from "./maintenance-recording-wire.ts";
import type { CreateRecorderResult, RecorderRequest } from "./recording-wire.ts";
export type { CreateRecorderResult, RecorderRequest, RecorderInvocation, RecorderReference, RecorderSource, RecorderStage, RecorderTerminal, RecorderDraft, RecorderCode, PreflightResult, SubmitResult, FinishResult } from "./recording-wire.ts";
import { isAbsolute } from "node:path";
import { captureRequest, failure, nativeFailure, plainData, validateReply } from "./admission-wire.ts";
import type { AdmissionReadRequest, AdmissionReadResult } from "./admission-wire.ts";
export type { AdmissionReadRequest, AdmissionReadResult, AdmissionDescriptor, AdmissionAnchor, ReadErrorCode } from "./admission-wire.ts";

import type { InstalledReflectorCandidateRequest, InstalledReflectorCandidateResult } from "./owner-reflector-candidate.ts";
export type * from "./owner-reflector-candidate.ts";
const STORE_SCHEMA_VERSION = 23;

/** Development shape only. No authorization, native ACK or runnable work. */
export interface BindingInfo {
  apiVersion: 36;
  historicalFragmentWireVersion: 1;
  memoryViewWireVersion: 1;
  runtimeStoreWireVersion: 3;
  workWireVersion: 1;
  stageWireVersion: 3;
  sourceWireVersion: 1;
  jsonWireVersion: 1;
  coreVersion: string;
  storeSchemaVersion: typeof STORE_SCHEMA_VERSION;
  admissionWireVersion: 1;
  recordingWireVersion: 1;
}
export interface NativeBinding {
  readonly runtimeStore: RuntimeStore;
  getBindingInfo(): BindingInfo;
  createWorkCoordinator(maxWorkers?: number): CreateWorkCoordinatorResult;
  planHistoricalFragments(request: PlanHistoricalFragmentsRequest): Promise<HistoricalFragmentResult<HistoricalFragmentPlan>>;
  renderHistoricalFragment(request: RenderHistoricalFragmentRequest): Promise<HistoricalFragmentResult<HistoricalRenderedFragment>>;
  inspectJson(request: JsonInspectRequest): Promise<JsonInspectResult>;
  prepareSourceFields(request: SourcePrepareRequest): Promise<SourcePrepareResult>;
  prepareStageCandidate(request: StageCandidateRequest): Promise<StageCandidateResult>;
  prepareInstalledObserverCandidate(request: InstalledObserverCandidateRequest): Promise<InstalledObserverCandidateResult>;
  prepareInstalledReflectorCandidate(request: InstalledReflectorCandidateRequest): Promise<InstalledReflectorCandidateResult>;
  prepareInstalledMaintenanceCandidate(request: InstalledMaintenanceCandidateRequest): Promise<InstalledMaintenanceCandidateResult>;
  prepareMaintenanceCandidate(request: MaintenanceCandidateRequest): Promise<MaintenanceCandidateResult>;
  renderCurrentMemory(input: CapturedMemoryInput): Promise<RenderCurrentMemoryResult>;
  renderOwnerCurrentMemory(input: CapturedOwnerMemoryInput): Promise<RenderOwnerCurrentMemoryResult>;
  selectOwnerMemoryOrientation(input: CapturedOwnerMemoryInput & { readonly maxRecords: number; readonly maxTextBytes: number }): Promise<SelectOwnerMemoryOrientationResult>;
  compareOwnerMaintenance(input: OwnerMaintenanceComparisonInput): Promise<CompareOwnerMaintenanceResult>;
  compareMaintenance(input: MaintenanceComparisonInput): Promise<CompareMaintenanceResult>;
  compareProjectionCost(input: ProjectionCostInput): Promise<CompareProjectionCostResult>;
  selectMemoryOrientation(input: CapturedMemoryInput & { readonly maxRecords: number; readonly maxTextBytes: number }): Promise<SelectMemoryOrientationResult>;
  readAdmission(request: AdmissionReadRequest): Promise<AdmissionReadResult>;
  createRecorder(request: RecorderRequest): Promise<CreateRecorderResult>;
  createMaintenanceRecorder(request: MaintenanceRecorderRequest): Promise<CreateMaintenanceRecorderResult>;
}
const require = createRequire(import.meta.url);
const semver = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$/;
function bindingInfo(value: unknown): BindingInfo {
  const info = plainData(value, ["apiVersion", "historicalFragmentWireVersion", "coreVersion", "storeSchemaVersion", "admissionWireVersion", "recordingWireVersion", "jsonWireVersion", "sourceWireVersion", "stageWireVersion", "runtimeStoreWireVersion", "workWireVersion", "memoryViewWireVersion"]);
  if (info.memoryViewWireVersion !== 1 || info.workWireVersion !== 1 || info.apiVersion !== 36 || info.historicalFragmentWireVersion !== 1 || info.runtimeStoreWireVersion !== 3 || info.stageWireVersion !== 3 || info.sourceWireVersion !== 1 || info.jsonWireVersion !== 1 || info.storeSchemaVersion !== STORE_SCHEMA_VERSION || info.admissionWireVersion !== 1 || info.recordingWireVersion !== 1
    || typeof info.coreVersion !== "string" || info.coreVersion.length > 256
    || info.coreVersion.trim() !== info.coreVersion || !semver.test(info.coreVersion)) throw new Error("INCOMPATIBLE_BINDING");
  return { apiVersion: 36, historicalFragmentWireVersion: 1, memoryViewWireVersion: 1, workWireVersion: 1, runtimeStoreWireVersion: 3, stageWireVersion: 3, sourceWireVersion: 1, coreVersion: info.coreVersion, storeSchemaVersion: STORE_SCHEMA_VERSION, admissionWireVersion: 1, recordingWireVersion: 1, jsonWireVersion: 1 };
}

/** Load only the explicit development addon. Never builds/downloads or falls back. */
export function loadNativeBinding(addonPath: string, diagnosticSink?: DiagnosticSink): NativeBinding {
  if (typeof addonPath !== "string" || !isAbsolute(addonPath)) throw new Error("NATIVE_LOAD_FAILURE");
  let getInfo: () => unknown;
  let read: (request: string) => unknown;
  let create: (request: string) => unknown;
  let inspect: (request: string) => unknown;
  let fragment: (request: string) => unknown;
  let prepare: (request: string) => unknown;
  let stage: (request: string) => unknown;
  let ownerMaintenance: (request: string) => unknown;
  let ownerStage: (request: string) => unknown;
  let memoryView: (request: string) => unknown;
  let runtime: RuntimeCommand;
  let work: (request: string) => unknown;
  try {
    const addon: unknown = require(addonPath);
    if (typeof addon !== "object" || addon === null) throw new Error();
    const info = Object.getOwnPropertyDescriptor(addon, "getBindingInfo");
    const admission = Object.getOwnPropertyDescriptor(addon, "readAdmission");
    const recorder = Object.getOwnPropertyDescriptor(addon, "createRecorder");
    const json = Object.getOwnPropertyDescriptor(addon, "inspectJson");
    const fragments = Object.getOwnPropertyDescriptor(addon, "historicalFragmentCommand");
    if (typeof fragments?.value !== "function") throw new Error();
    fragment = fragments.value.bind(addon);
    const source = Object.getOwnPropertyDescriptor(addon, "prepareSourceFields");
    const candidate = Object.getOwnPropertyDescriptor(addon, "prepareStageCandidate");
    const maintenanceCandidate = Object.getOwnPropertyDescriptor(addon, "prepareInstalledMaintenanceCandidate");
    if (typeof maintenanceCandidate?.value !== "function") throw new Error();
    ownerMaintenance = maintenanceCandidate.value.bind(addon);
    const ownerCandidate = Object.getOwnPropertyDescriptor(addon, "prepareInstalledReflectorCandidate");
    if (typeof ownerCandidate?.value !== "function") throw new Error();
    ownerStage = ownerCandidate.value.bind(addon);
    const memory = Object.getOwnPropertyDescriptor(addon, "prepareMemoryView");
    if (typeof memory?.value !== "function") throw new Error();
    memoryView = memory.value.bind(addon);
    const store = Object.getOwnPropertyDescriptor(addon, "runtimeStoreCommand");
    const coordinator = Object.getOwnPropertyDescriptor(addon, "createWorkCoordinator");
    if (typeof coordinator?.value !== "function") throw new Error();
    work = coordinator.value.bind(addon);
    if (typeof store?.value !== "function") throw new Error();
    runtime = store.value.bind(addon);
    if (typeof candidate?.value !== "function") throw new Error();
    stage = candidate.value.bind(addon);
    if (typeof json?.value !== "function" || typeof source?.value !== "function") throw new Error();
    inspect = json.value.bind(addon);
    prepare = source.value.bind(addon);
    if (typeof info?.value !== "function" || typeof admission?.value !== "function" || typeof recorder?.value !== "function") throw new Error();
    getInfo = info.value.bind(addon);
    read = admission.value.bind(addon);
    create = recorder.value.bind(addon);
  } catch { throw new Error("NATIVE_LOAD_FAILURE"); }
  const binding: NativeBinding = {
    runtimeStore: createRuntimeStore(runtime, diagnosticSink),
    getBindingInfo() {
      try { return bindingInfo(getInfo()); }
      catch { throw new Error("INCOMPATIBLE_BINDING"); }
    },
    createWorkCoordinator(maxWorkers) { return createWorkCoordinator(work, maxWorkers); },
    createRecorder(input) { return createRecorder(create, input); },
    createMaintenanceRecorder(input) { return createMaintenanceRecorder(create, input); },
    planHistoricalFragments(input) { return planHistoricalFragments(fragment, input); },
    renderHistoricalFragment(input) { return renderHistoricalFragment(fragment, input); },
    inspectJson(input) { return inspectJson(inspect, input); },
    prepareSourceFields(input) { return prepareSourceFields(prepare, input); },
    prepareStageCandidate(input) { return prepareStageCandidate(stage, input); },
    prepareInstalledObserverCandidate(input) { return prepareInstalledObserverCandidate(stage, input, inspect); },
    prepareInstalledReflectorCandidate(input) { return prepareInstalledReflectorCandidate(ownerStage, input); },
    prepareInstalledMaintenanceCandidate(input) { return prepareInstalledMaintenanceCandidate(ownerMaintenance, input); },
    prepareMaintenanceCandidate(input) { return prepareMaintenanceCandidate(memoryView, input); },
    renderCurrentMemory(input) { return renderCurrentMemory(memoryView, input); },
    renderOwnerCurrentMemory(input) { return renderOwnerCurrentMemory(memoryView, input); },
    selectOwnerMemoryOrientation(input) { return selectOwnerMemoryOrientation(memoryView, input); },
    compareOwnerMaintenance(input) { return compareOwnerMaintenance(memoryView, input); },
    compareMaintenance(input) { return compareMaintenance(memoryView, input); },
    compareProjectionCost(input) { return compareProjectionCost(memoryView, input); },
    selectMemoryOrientation(input) { return selectMemoryOrientation(memoryView, input); },
    async readAdmission(input) {
      let request: ReturnType<typeof captureRequest>;
      try { request = captureRequest(input); }
      catch { return failure("INVALID_REQUEST"); }
      let reply: unknown;
      try { reply = await read(request.json); }
      catch (error) { return nativeFailure(error); }
      try { return validateReply(reply, request); }
      catch { return failure("INVALID_REPLY"); }
    },
  };
  binding.getBindingInfo();
  return binding;
}

/** Resolve only the addon shipped by this core package. */
export function packagedNativePath(): string {
  return fileURLToPath(new URL(`../native/${currentNativeTarget()}/om-node.node`, import.meta.url));
}
export function loadPackagedNativeBinding(diagnosticSink?: DiagnosticSink): NativeBinding {
  return loadNativeBinding(packagedNativePath(), diagnosticSink);
}
