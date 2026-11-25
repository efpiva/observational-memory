import { randomUUID } from "node:crypto";
import { observeOperation } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import type { Admission, InputManifest, PolicyBoundary, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { policyScope, scope } from "@efpiva/observational-memory/recording-wire";
import type { EvidenceTimestamp, RecorderDraft } from "@efpiva/observational-memory/recording-wire";
import type { MemoryRecord, RuntimeResult, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { ServiceDriveContext } from "./service.ts";
import type { CandidateInventory, StageCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import { inputHash } from "./worker-input.ts";
import { verifyResponsesReceipt } from "./responses-evidence.ts";
import type { createNativeStageWorkers } from "./workers.ts";
import { workerRefusalDetail } from "./stage-worker-diagnostics.ts";
import type { StageWorkerRefusalDetail } from "./stage-worker-diagnostics.ts";
export type { StageWorkerRefusalDetail } from "./stage-worker-diagnostics.ts";

export const STAGE_DRIVER_CODES = ["OM_STAGE_PREPARATION_REFUSED", "OM_STAGE_WORKER_REFUSED", "OM_STAGE_RECEIPT_REFUSED", "OM_STAGE_POLICY_REFUSED", "OM_STAGE_COMMIT_UNCONFIRMED", "OM_STAGE_CANCELLED", "OM_STAGE_DRIVER_FAILED"] as const;
export type StageDriverDiagnostic = typeof STAGE_DRIVER_CODES[number];
export const notConfigured = Object.freeze({ kind: "not_configured" } as const);
export const unknownTime = Object.freeze({ kind: "unknown" } as const);
export const equal = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
export const canonicalScope = (s: RuntimeScope | PolicyScope): PolicyScope => policyScope(scope({ ...s, nativeGeneration: s.nativeGeneration ?? undefined }, false));
export const sameScope = (a: RuntimeScope | PolicyScope, b: RuntimeScope | PolicyScope): boolean => equal(canonicalScope(a), canonicalScope(b));
export class StageRefusal extends Error {
  readonly code: StageDriverDiagnostic;
  readonly detail?: StageWorkerRefusalDetail;
  constructor(code: StageDriverDiagnostic, detail?: StageWorkerRefusalDetail) {
    super(code); this.code = code;
    if (code === "OM_STAGE_WORKER_REFUSED" && detail) Object.defineProperty(this, "detail", { value: Object.freeze(detail), writable: false, configurable: false });
  }
}
export function refuse(code: StageDriverDiagnostic): never { throw new StageRefusal(code); }
export function live(signal: AbortSignal): void { if (signal.aborted) refuse("OM_STAGE_CANCELLED"); }
function sharedTime(times: readonly EvidenceTimestamp[]): EvidenceTimestamp {
  const first = times[0];
  return first?.kind === "unix_millis" && times.every(t => t.kind === "unix_millis" && t.value === first.value) ? first : unknownTime;
}
/** Shared draft conversion. Admission stays operation-owned, with no inferred label. */
export function admittedStageRecord(record: RecorderDraft, admitted: Admission, derivation: MemoryRecord["derivation"], times: readonly EvidenceTimestamp[]): MemoryRecord {
  return { id: randomUUID(), text: record.text, derivation, metadata: {
    sourceTime: sharedTime(times), eventTime: unknownTime, importance: record.importance,
    proposedClassification: admitted.proposed, admittedClassification: admitted.admitted, policyRevision: null, explanation: null,
  } };
}
/** Match stage-candidate.ts's exact role order and property spelling, including scope conversion. */
function inventory(request: StageCandidateRequest): readonly CandidateInventory[] {
  return [
    ...(request.stage === "observer" ? request.sources.map(s => ({ role: "source" as const, id: s.source.entryId, scope: canonicalScope(s.scope), contentDigest: s.source.contentDigest, classification: s.classification }))
      : request.observations.map(v => ({ role: "observation" as const, id: v.id, scope: canonicalScope(v.scope), contentDigest: v.contentDigest, classification: v.classification }))),
    ...request.orientation.map(v => ({ role: "orientation" as const, id: v.id, scope: canonicalScope(v.scope), contentDigest: v.contentDigest, classification: v.classification })),
  ];
}
/** One publication operation. Preparation, cursors and confirmation remain origin-owned. */
export async function publishStage<T>(options: {
  readonly context: ServiceDriveContext;
  readonly request: StageCandidateRequest;
  readonly runStage: ReturnType<typeof createNativeStageWorkers>["runStage"];
  readonly createPolicy: (manifest: InputManifest) => PolicyBoundary;
  readonly commit: (databasePath: string, batchId: string, records: readonly MemoryRecord[]) => Promise<RuntimeResult<T>>;
  readonly confirmed: (result: T, records: readonly MemoryRecord[]) => boolean;
  readonly telemetry?: TelemetryObserver;
}): Promise<void> {
  const { context, request } = options;
  const observation = observeOperation(options.telemetry, request.stage);
  let issued = false;
  try {
    live(context.signal);
    if (!sameScope(request.scope, context.dispatch.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
    const candidateInventory = inventory(request);
    const manifest: InputManifest = candidateInventory.map(({ role, ...rest }) => ({ kind: role, ...rest }));
    const policy = options.createPolicy(manifest);
    try {
      const result = await options.runStage(request, policy, { signal: context.signal });
      live(context.signal);
      const workerRefused = (branch: StageWorkerRefusalDetail["branch"]): never => {
        throw new StageRefusal("OM_STAGE_WORKER_REFUSED", workerRefusalDetail(context, request.stage, branch, result));
      };
      if (result.status !== "finished") return workerRefused("error_result");
      if (result.result.status !== "draft") return workerRefused("non_draft");
      const draft = result.result;
      if (draft.stage !== request.stage) workerRefused("stage_mismatch");
      if (!sameScope(draft.scope, request.scope)) workerRefused("scope_mismatch");
      if (result.inputAccounting !== "host_reported_prepared_input" || result.tokenFit !== "native_pre_prompt_estimate"
        || result.preparedInput?.manifestHash !== inputHash(JSON.stringify(candidateInventory))
        || !verifyResponsesReceipt(result.responses, result.preparedInput)) refuse("OM_STAGE_RECEIPT_REFUSED");
      const records: MemoryRecord[] = [];
      for (const record of draft.records) {
        const admitted = await policy.admitClassification({ manifest, proposed: record.proposedClassification });
        if (admitted.status !== "allowed") refuse("OM_STAGE_POLICY_REFUSED");
        let derivation: MemoryRecord["derivation"], times: readonly EvidenceTimestamp[];
        if (request.stage === "observer" && "sources" in record) {
          derivation = { kind: "observation", sources: record.sources };
          times = record.sources.map(s => s.timestamp);
        } else if (request.stage === "reflector" && "observations" in record) {
          derivation = { kind: "reflection", observationIds: record.observations.map(o => o.id) };
          times = record.observations.map(o => request.observations.find(v => v.id === o.id)?.sourceTime ?? unknownTime);
        } else return workerRefused("incompatible_derivation");
        records.push(admittedStageRecord(record, admitted.value, derivation, times));
      }
      const storage = await policy.resolveStorage();
      if (storage.status !== "allowed" || storage.value.mode !== "local_database" || storage.value.databasePath !== context.binding.identity.databasePath) refuse("OM_STAGE_POLICY_REFUSED");
      // Keep the exact identity owned by this in-flight operation, even if its effect is unconfirmed.
      const databasePath = storage.value.databasePath, batchId = randomUUID();
      const committed = await policy.guard({ action: "commit", manifest }, access => {
        if (!sameScope(access.context.scope, request.scope)) refuse("OM_STAGE_POLICY_REFUSED");
        const admittedRecords = records.map(r => ({ ...r, metadata: { ...r.metadata, policyRevision: access.context.policyRevision } }));
        // No await or abort race between this last cancellation check and native issuance.
        live(context.signal);
        issued = true;
        return options.commit(databasePath, batchId, admittedRecords);
      });
      // A denied post-effect guard or failed command is unconfirmed, not rollback.
      if (committed.status !== "allowed" || committed.value.status !== "ok" || !options.confirmed(committed.value.result, records)) refuse("OM_STAGE_COMMIT_UNCONFIRMED");
      observation.end({ outcome: records.length ? "saved" : "clean_empty", records: records.length });
    } finally { policy.dispose(); }
  } catch (error) {
    observation.end({ outcome: issued ? "unconfirmed" : context.signal.aborted ? "cancelled" : "refused" });
    throw error;
  }
}
export function reportStageFailure(error: unknown, signal: AbortSignal, diagnostic: (code: StageDriverDiagnostic, detail?: StageWorkerRefusalDetail) => void): void {
  try {
    const code = error instanceof StageRefusal ? error.code : signal.aborted ? "OM_STAGE_CANCELLED" : "OM_STAGE_DRIVER_FAILED";
    const detail = error instanceof StageRefusal && code === "OM_STAGE_WORKER_REFUSED" ? error.detail : undefined;
    if (detail) diagnostic(code, detail); else diagnostic(code);
  } catch { /* No diagnostic authority. */ }
}
