import { randomUUID } from "node:crypto";
import { observeOperation } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { ACCEPTED_MESSAGE_PROFILE } from "./host/source-content.ts";
import { selectAcceptedBatchFields } from "./host/source-prepare.ts";
import type { InputManifest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { policyScope, scope } from "@efpiva/observational-memory/recording-wire";
import type { EvidenceTimestamp } from "@efpiva/observational-memory/recording-wire";
import type { MemoryRecord, ObserverInput, ReflectorInput, RuntimeScope, StageCommitResult } from "@efpiva/observational-memory/runtime-store";
import type { ServiceDriveContext } from "./service.ts";
import type { CandidateInventory, MemoryView, StageCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import { inputHash } from "./worker-input.ts";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import type { createNativeStageWorkers } from "./workers.ts";

export const STAGE_DRIVER_CODES = ["OM_STAGE_PREPARATION_REFUSED", "OM_STAGE_WORKER_REFUSED", "OM_STAGE_RECEIPT_REFUSED", "OM_STAGE_POLICY_REFUSED", "OM_STAGE_COMMIT_UNCONFIRMED", "OM_STAGE_CANCELLED", "OM_STAGE_DRIVER_FAILED"] as const;
export type StageDriverDiagnostic = typeof STAGE_DRIVER_CODES[number];
const nc = Object.freeze({ kind: "not_configured" } as const);
const unknownTime = Object.freeze({ kind: "unknown" } as const);
const equal = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
const canonicalScope = (s: RuntimeScope | PolicyScope): PolicyScope => policyScope(scope({ ...s, nativeGeneration: s.nativeGeneration ?? undefined }, false));
const sameScope = (a: RuntimeScope | PolicyScope, b: RuntimeScope | PolicyScope): boolean => equal(canonicalScope(a), canonicalScope(b));
class Refusal extends Error {
  readonly code: StageDriverDiagnostic;
  constructor(code: StageDriverDiagnostic) { super(code); this.code = code; }
}
function refuse(code: StageDriverDiagnostic): never { throw new Refusal(code); }
function live(signal: AbortSignal): void { if (signal.aborted) refuse("OM_STAGE_CANCELLED"); }
function sharedTime(times: readonly EvidenceTimestamp[]): EvidenceTimestamp {
  const first = times[0];
  return first?.kind === "unix_millis" && times.every(t => t.kind === "unix_millis" && t.value === first.value) ? first : unknownTime;
}
function observationView(scope: PolicyScope, item: ReflectorInput["observations"][number]): MemoryView {
  const { record, contentDigest } = item;
  return { scope, id: record.id, recordKind: "observation", text: record.text, contentDigest,
    sourceTime: record.metadata.sourceTime, eventTime: record.metadata.eventTime,
    importance: record.metadata.importance, classification: record.metadata.admittedClassification };
}
/** Match stage-candidate.ts's exact role order and property spelling, including scope conversion. */
function inventory(request: StageCandidateRequest): readonly CandidateInventory[] {
  return [
    ...(request.stage === "observer" ? request.sources.map(s => ({ role: "source" as const, id: s.source.entryId, scope: canonicalScope(s.scope), contentDigest: s.source.contentDigest, classification: s.classification }))
      : request.observations.map(v => ({ role: "observation" as const, id: v.id, scope: canonicalScope(v.scope), contentDigest: v.contentDigest, classification: v.classification }))),
    ...request.orientation.map(v => ({ role: "orientation" as const, id: v.id, scope: canonicalScope(v.scope), contentDigest: v.contentDigest, classification: v.classification })),
  ];
}
function confirmed(result: StageCommitResult, input: ObserverInput | ReflectorInput, records: readonly MemoryRecord[]): boolean {
  const cursor = "messages" in input ? { stage: "observer", capturedRevision: input.capturedRevision }
    : { stage: "reflector", after: input.observations[input.observations.length - 1].coordinate };
  const floor = "messages" in input ? input.capturedRevision : input.observations[input.observations.length - 1].coordinate.revision;
  return result.stageRevision === (BigInt(input.expectedStageRevision) + 1n).toString()
    && BigInt(result.scopeRevision) > BigInt(floor) && equal(result.cursor, cursor) && equal(result.recordIds, records.map(r => r.id));
}

/** One finite pass. Rust owns pending work; policy and the store own publication authority. */
export function createStageDriver(options: {
  readonly binding: Pick<NativeBinding, "inspectJson" | "prepareSourceFields" | "runtimeStore">;
  readonly workers: Pick<ReturnType<typeof createNativeStageWorkers>, "runStage">;
  readonly diagnostic: (code: StageDriverDiagnostic) => void;
  readonly telemetry?: TelemetryObserver;
}): (context: ServiceDriveContext) => Promise<WorkOutcome> {
  const selection = { inspectJson: options.binding.inspectJson.bind(options.binding), prepareSourceFields: options.binding.prepareSourceFields.bind(options.binding) };
  const store = options.binding.runtimeStore;
  const commitObserver = store.commitObserver.bind(store), commitReflector = store.commitReflector.bind(store);
  const runStage = options.workers.runStage.bind(options.workers), diagnostic = options.diagnostic;
  return async context => {
    try {
      const refresh = () => { live(context.signal); return context.refresh(); };
      const firstWake = refresh().wake;
      const observer = await context.access.prepareObserver();
      let saved = false;
      async function publish(input: ObserverInput | ReflectorInput, request: StageCandidateRequest): Promise<void> {
        const observation = observeOperation(options.telemetry, request.stage);
        let issued = false;
        try {
        live(context.signal);
        if (!sameScope(input.scope, context.dispatch.scope) || !sameScope(request.scope, input.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
        const candidateInventory = inventory(request);
        const manifest: InputManifest = candidateInventory.map(({ role, ...rest }) => ({ kind: role, ...rest }));
        const policy = context.access.createStagePolicy(manifest);
        try {
          const result = await runStage(request, policy, { signal: context.signal });
          live(context.signal);
          if (result.status !== "finished" || result.result.status !== "draft") refuse("OM_STAGE_WORKER_REFUSED");
          const draft = result.result;
          if (draft.stage !== request.stage || !sameScope(draft.scope, request.scope)) refuse("OM_STAGE_WORKER_REFUSED");
          if (result.inputAccounting !== "host_reported_prepared_input" || result.tokenFit !== "native_pre_prompt_estimate"
            || result.preparedInput?.manifestHash !== inputHash(JSON.stringify(candidateInventory))) refuse("OM_STAGE_RECEIPT_REFUSED");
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
            } else return refuse("OM_STAGE_WORKER_REFUSED");
            records.push({ id: randomUUID(), text: record.text, derivation, metadata: {
              sourceTime: sharedTime(times), eventTime: unknownTime, importance: record.importance,
              proposedClassification: admitted.value.proposed, admittedClassification: admitted.value.admitted, policyRevision: null, explanation: null,
            } });
          }
          const storage = await policy.resolveStorage();
          if (storage.status !== "allowed" || storage.value.mode !== "local_database" || storage.value.databasePath !== context.binding.identity.databasePath) refuse("OM_STAGE_POLICY_REFUSED");
          const databasePath = storage.value.databasePath, batchId = randomUUID();
          const committed = await policy.guard({ action: "commit", manifest }, access => {
            if (!sameScope(access.context.scope, input.scope)) refuse("OM_STAGE_POLICY_REFUSED");
            const admittedRecords = records.map(r => ({ ...r, metadata: { ...r.metadata, policyRevision: access.context.policyRevision } }));
            // No await or abort race between this last cancellation check and native issuance.
            live(context.signal);
            issued = true;
            return "messages" in input
              ? commitObserver({ databasePath, scope: input.scope, input, batchId, records: admittedRecords })
              : commitReflector({ databasePath, scope: input.scope, input, batchId, records: admittedRecords });
          });
          // A denied post-effect guard or failed command is unconfirmed, not rollback.
          if (committed.status !== "allowed" || committed.value.status !== "ok" || !confirmed(committed.value.result, input, records)) refuse("OM_STAGE_COMMIT_UNCONFIRMED");
          saved = true;
          observation.end({ outcome: records.length ? "saved" : "clean_empty", records: records.length });
        } finally { policy.dispose(); }
        } catch (error) {
          observation.end({ outcome: issued ? "unconfirmed" : context.signal.aborted ? "cancelled" : "refused" });
          throw error;
        }
      }
      if (observer) {
        if (!sameScope(observer.scope, context.dispatch.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
        const selected = await selectAcceptedBatchFields(selection, ACCEPTED_MESSAGE_PROFILE,
          observer.messages.map(m => ({ sourceId: m.binding.source.entryId, rawJson: m.rawJson })));
        if (selected.status !== "selected_fields") refuse("OM_STAGE_PREPARATION_REFUSED");
        refresh();
        const orientation = await context.access.readOrientation(observer.processingStart), bound = canonicalScope(observer.scope);
        await publish(observer, { stage: "observer", scope: bound, classificationMode: "not_configured", orientation, maxOutputBytes: 2 * 1024 * 1024,
          sources: observer.messages.map((m, i) => ({ fields: selected.sources[i], scope: bound, source: m.binding.source, classification: nc })) });
      }
      refresh();
      const reflector = await context.access.prepareReflector();
      if (reflector) {
        if (!sameScope(reflector.scope, context.dispatch.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
        refresh();
        const orientation = await context.access.readOrientation(reflector.processingStart), bound = canonicalScope(reflector.scope);
        const observations = reflector.observations.map(o => observationView(bound, o));
        const citable = new Set(observations.map(o => o.id));
        await publish(reflector, { stage: "reflector", scope: bound, classificationMode: "not_configured", observations,
          // An observation already supplied as citable evidence is not a second orientation role.
          orientation: orientation.filter(o => !citable.has(o.id)), maxOutputBytes: 2 * 1024 * 1024 });
      }
      if (saved) return "yield";
      return refresh().wake === firstWake ? "caught_up" : "yield";
    } catch (error) {
      try { diagnostic(error instanceof Refusal ? error.code : context.signal.aborted ? "OM_STAGE_CANCELLED" : "OM_STAGE_DRIVER_FAILED"); } catch { /* No diagnostic authority. */ }
      return "failed";
    }
  };
}
