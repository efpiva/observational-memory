import type { MemoryOwner, OwnerRecordHeader } from "../runtime-store.ts";
/** Internal v3 contract. No SDK, native bridge or production labeling authority. */
export const POLICY_API_VERSION = 3;
export const POLICY_LIMITS = Object.freeze({
  manifestItems: 128,
  opaqueBytes: 1024,
  labels: 128,
  explanationBytes: 8192,
  manifestBytes: 256 * 1024,
  databasePathBytes: 4096,
});

/** All nine identity dimensions must survive the eventual core wire conversion. */
export interface PolicyScope {
  readonly hostNamespace: string;
  readonly persistenceDomain: string;
  readonly agentId: string;
  readonly nativeStoreId: string;
  readonly sessionKey: string;
  readonly sessionId: string;
  readonly lineageId: string;
  readonly nativeGeneration?: string;
  readonly pluginScopeEpoch: string;
}
export interface PolicyContext {
  readonly scope: PolicyScope;
  readonly policyRevision: string;
  readonly classificationMode: "not_configured" | "required";
  readonly trustedCaller: string;
}
export type ClassificationBasis = "inherited" | "inferred" | "mixed";
export type Classification =
  | { readonly kind: "not_configured" }
  | {
      readonly kind: "uncertain";
      readonly catalogId: string | null;
      readonly labelIds: readonly string[];
      readonly basis: ClassificationBasis | null;
      readonly explanation: string;
    }
  | {
      readonly kind: "classified";
      readonly catalogId: string;
      readonly labelIds: readonly string[];
      readonly basis: ClassificationBasis;
      readonly explanation: string | null;
    };
export type InputKind = "source" | "observation" | "reflection" | "orientation" | "search" | "read";
export interface ManifestItem {
  readonly kind: InputKind;
  readonly id: string;
  readonly scope: PolicyScope;
  readonly contentDigest: string;
  readonly classification: Classification;
}
export type InputManifest = readonly ManifestItem[];
export type GuardAction =
  | "source_access" | "record_access" | "search_rank" | "model_request"
  | "embedding_request" | "native_history_container_read" | "owner_record_read" | "installed_observer_disclosure" | "installed_reflector_disclosure" | "installed_maintenance_disclosure" | "installed_maintenance_tool_delivery" | "commit";
export interface EmbeddingProfileBinding {
  readonly protocol: "openai-compatible";
  readonly provider: string;
  readonly model: string;
  readonly profileVersion: string;
  readonly dimensions: number;
  readonly auth: "host-api-key";
}
export interface EmbeddingInputBinding {
  readonly kind: "observation" | "reflection" | "search";
  readonly id: string;
  readonly serializedDigest: string;
  readonly serializedBytes: number;
}
export interface EmbeddingRequestBinding {
  readonly profile: EmbeddingProfileBinding;
  readonly destination: { readonly url: string; readonly method: "POST" };
  readonly purpose: "documents" | "query";
  readonly inputs: readonly EmbeddingInputBinding[];
  readonly bodyDigest: string;
  readonly bodyBytes: number;
}
export interface EmbeddingGuardRequest {
  readonly action: "embedding_request";
  readonly manifest: InputManifest;
  readonly embedding: EmbeddingRequestBinding;
}
/** Domain-separated digest of method-owned bounded metadata, never source bodies.
 * Only the exact background intake host may approve the matching operation. */
export interface NativeHistoryContainerGuardRequest {
  readonly action: "native_history_container_read";
  readonly manifest: InputManifest;
  readonly container: { readonly bindingDigest: string };
}
/** Exact owner body permission, independent of the invoker's source generation. */
export interface OwnerRecordReadGuardRequest {
  readonly action: "owner_record_read";
  readonly manifest: InputManifest;
  readonly ownerRecord: {
    readonly owner: MemoryOwner;
    readonly window: string;
    readonly cut: string;
    readonly header: OwnerRecordHeader;
  };
}
/** Independent model disclosure, not a source/body-read or publication grant. */
export interface InstalledObserverDisclosureRequest {
  readonly action: "installed_observer_disclosure";
  readonly manifest: InputManifest;
  readonly disclosure: {
    readonly version: 1;
    readonly ownerOrientation: import("../stage-candidate.ts").OwnerOrientationBinding;
    readonly worker: { readonly agentId: string; readonly provider: string; readonly model: string; readonly api: "openai-responses" };
    readonly promptVersion: "om-observer-v5";
    readonly candidateDigest: string;
    readonly sourceAuthorityDigest: string;
  };
}
/** Exact owner-page model disclosure. Manifest is caller context, not source identity. */
export interface InstalledReflectorDisclosureRequest {
  readonly action: "installed_reflector_disclosure";
  readonly manifest: InputManifest;
  readonly disclosure: {
    readonly version: 1;
    readonly owner: import("../runtime-store.ts").MemoryOwnerBinding;
    readonly pageDigest: string;
    readonly inventoryDigest: string;
    readonly candidateDigest: string;
    readonly promptVersion: "om-reflector-v5";
    readonly worker: { readonly agentId: string; readonly provider: string; readonly model: string; readonly api: "openai-responses" };
  };
}
/** Initial checked candidate only. No dynamic search/read/tool-result authority. */
export interface InstalledMaintenanceDisclosureRequest {
  readonly action: "installed_maintenance_disclosure";
  readonly manifest: InputManifest;
  readonly disclosure: {
    readonly version: 1;
    readonly identity: import("../owner-memory-view.ts").CapturedOwnerMemoryIdentity;
    readonly recordKind: "observation" | "reflection";
    readonly stage: "observation_maintenance" | "reflection_maintenance";
    readonly promptVersion: "om-observation-maintenance-v1" | "om-reflection-maintenance-v1";
    readonly inventory: import("../owner-maintenance-candidate.ts").OwnerMaintenanceCandidate["inputInventory"];
    readonly inventoryDigest: string;
    readonly candidateDigest: string;
    readonly worker: { readonly agentId: string; readonly provider: string; readonly model: string; readonly api: "openai-responses" };
  };
}
/** Content-free cumulative commitments. Owner evidence has no source generation. */
export type MaintenanceDeliveryEvidence = {
  readonly kind: "owner_excerpt"; readonly key: string; readonly owner: MemoryOwner;
  readonly window: string; readonly cut: string; readonly id: string; readonly recordKind: "observation" | "reflection";
  readonly integrityDigest: string; readonly payloadDigest: string; readonly membershipDigest: string;
  readonly classification: { readonly kind: "not_configured" }; readonly citable: false;
  readonly nodeDigest: string; readonly nodeBytes: number;
} | {
  readonly kind: "owner_record"; readonly key: string; readonly owner: MemoryOwner;
  readonly window: string; readonly cut: string; readonly id: string; readonly recordKind: "observation" | "reflection";
  readonly integrityDigest: string; readonly payloadDigest: string; readonly membershipDigest: string;
  readonly classification: { readonly kind: "not_configured" };
  readonly nodeDigest: string; readonly nodeBytes: number;
} | {
  readonly kind: "terminal_source"; readonly key: string; readonly scope: import("../runtime-store.ts").RuntimeScope;
  readonly sourceId: string; readonly sourceDigest: string; readonly originDigest: string;
  readonly containerDigest: string; readonly manifestDigest: string; readonly nodeDigest: string; readonly nodeBytes: number;
};
/** Dynamic exact-tool delivery, independent of initial candidate and read grants. */
export interface InstalledMaintenanceToolDeliveryRequest {
  readonly action: "installed_maintenance_tool_delivery";
  readonly manifest: InputManifest;
  readonly delivery: {
    readonly version: 1; readonly initial: InstalledMaintenanceDisclosureRequest;
    readonly invocationId: string; readonly callId: string; readonly projectedCallId: string; readonly tool: "read_memory" | "search_memory";
    readonly argumentsDigest: string; readonly outputBytes: number; readonly outputDigest: string;
    readonly evidence: readonly MaintenanceDeliveryEvidence[]; readonly evidenceDigest: string;
    readonly part: "owner" | "source"; readonly selected: string | null;
  };
}
export type GuardRequest = InstalledMaintenanceToolDeliveryRequest | EmbeddingGuardRequest | NativeHistoryContainerGuardRequest | OwnerRecordReadGuardRequest | InstalledObserverDisclosureRequest | InstalledReflectorDisclosureRequest | InstalledMaintenanceDisclosureRequest | {
  readonly action: Exclude<GuardAction, "embedding_request" | "native_history_container_read" | "owner_record_read" | "installed_observer_disclosure" | "installed_reflector_disclosure" | "installed_maintenance_disclosure" | "installed_maintenance_tool_delivery">;
  readonly manifest: InputManifest;
  readonly proposed?: Classification;
};
export interface AdmissionRequest {
  readonly manifest: InputManifest;
  readonly proposed: Classification;
}
export interface ExposureRequest extends AdmissionRequest {
  readonly contentDigest: string;
  readonly use: "projection" | "recall";
}
export interface Admission {
  readonly proposed: Classification;
  readonly admitted: Classification;
}
export type AccessRequest = GuardRequest
  | (AdmissionRequest & { readonly action: "classification_admission" })
  | (ExposureRequest & { readonly action: "projection" | "recall" })
  | { readonly action: "storage_resolution"; readonly manifest: InputManifest };
export interface AccessBinding {
  readonly context: PolicyContext;
  readonly request: AccessRequest;
}
export interface ExposureBinding {
  readonly context: PolicyContext;
  readonly contentDigest: string;
  readonly use: "projection" | "recall";
  readonly manifest: InputManifest;
  readonly proposed: Classification;
  readonly admitted: Classification;
}
export interface ApprovedStorage {
  readonly context: PolicyContext;
  readonly mode: "local_database";
  readonly databasePath: string;
}
export type Decision = { readonly status: "allowed" } | { readonly status: "denied" };
export type FailureStatus = "denied" | "stale" | "unavailable" | "invalid";
export type FailureCode =
  | "access_denied" | "policy_denied" | "exposure_denied" | "storage_denied"
  | "boundary_invalidated" | "boundary_disposed" | "context_changed"
  | "authority_unavailable" | "effect_failed" | "invalid_configuration"
  | "invalid_request" | "invalid_authority_reply" | "binding_mismatch"
  | "classification_mode";
export type Outcome<T> =
  | { readonly status: "allowed"; readonly value: T }
  | { readonly status: FailureStatus; readonly code: FailureCode };

/** Replies are unknown deliberately: every capability reply is validated at runtime. */
export interface PolicyHost {
  readonly apiVersion: 3;
  readonly installedObserverDisclosureVersion?: 1;
  readonly installedReflectorDisclosureVersion?: 1;
  readonly installedMaintenanceDisclosureVersion?: 1;
  readonly installedMaintenanceToolDeliveryVersion?: 1;
  readonly installedMaintenanceSearchDeliveryVersion?: 1;
  resolvePolicyContext(scope: PolicyScope): unknown | Promise<unknown>;
  authorizeAccess(binding: AccessBinding): unknown | Promise<unknown>;
  attachExposure(binding: ExposureBinding): unknown | Promise<unknown>;
  resolveStorage(context: PolicyContext): unknown | Promise<unknown>;
  subscribeInvalidation(scope: PolicyScope, invalidate: () => void): () => void;
}
export interface Policy {
  readonly apiVersion: 3;
  readonly installedObserverDisclosureVersion?: 1;
  readonly installedReflectorDisclosureVersion?: 1;
  readonly installedMaintenanceDisclosureVersion?: 1;
  readonly installedMaintenanceToolDeliveryVersion?: 1;
  readonly installedMaintenanceSearchDeliveryVersion?: 1;
  authorizeAccess(binding: AccessBinding): unknown | Promise<unknown>;
  admitClassification(context: PolicyContext, request: AdmissionRequest): unknown | Promise<unknown>;
  authorizeExposure(binding: ExposureBinding): unknown | Promise<unknown>;
  authorizeStorage(storage: ApprovedStorage): unknown | Promise<unknown>;
}
export interface PolicyFactory {
  readonly apiVersion: 3;
  create(): Policy;
}
export interface PolicyBoundary {
  /** Synthetic callback only. Real effects must enforce authority at their effect point.
   * Projection and recall must use expose(), never the generic guard.
   */
  guard<T>(request: GuardRequest, effect: (binding: AccessBinding) => T | Promise<T>): Promise<Outcome<T>>;
  admitClassification(request: AdmissionRequest): Promise<Outcome<Admission>>;
  expose<T>(request: ExposureRequest, consumer: (binding: ExposureBinding) => T | Promise<T>): Promise<Outcome<T>>;
  resolveStorage(): Promise<Outcome<ApprovedStorage>>;
  dispose(): void;
}
