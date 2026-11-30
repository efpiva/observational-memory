import type { TelemetryObserver } from "./telemetry.ts";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { ACCEPTED_MESSAGE_PROFILE } from "./host/source-content.ts";
import { selectAcceptedBatchFields } from "./host/source-prepare.ts";
import type { PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { MemoryRecord, ObserverInput, ReflectorInput, StageCommitResult } from "@efpiva/observational-memory/runtime-store";
import type { ServiceDriveContext } from "./service.ts";
import type { MemoryView, StageCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import type { createNativeStageWorkers } from "./workers.ts";
import { canonicalScope, equal, live, notConfigured as nc, publishStage, refuse, reportStageFailure, sameScope } from "./stage-publication.ts";
import type { StageDriverDiagnostic, StageWorkerRefusalDetail } from "./stage-publication.ts";
export { STAGE_DRIVER_CODES } from "./stage-publication.ts";
export type { StageDriverDiagnostic } from "./stage-publication.ts";

function observationView(scope: PolicyScope, item: ReflectorInput["observations"][number]): MemoryView {
  const { record, contentDigest } = item;
  return { scope, id: record.id, recordKind: "observation", text: record.text, contentDigest,
    sourceTime: record.metadata.sourceTime, eventTime: record.metadata.eventTime,
    importance: record.metadata.importance, classification: record.metadata.admittedClassification };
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
  readonly diagnostic: (code: StageDriverDiagnostic, detail?: StageWorkerRefusalDetail) => void;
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
        if (!sameScope(input.scope, context.dispatch.scope) || !sameScope(request.scope, input.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
        await publishStage({ context, request, runStage, telemetry: options.telemetry,
          createPolicy: manifest => context.access.createStagePolicy(manifest),
          commit: (databasePath, batchId, records) => "messages" in input
            ? commitObserver({ databasePath, scope: input.scope, input, batchId, records })
            : commitReflector({ databasePath, scope: input.scope, input, batchId, records }),
          confirmed: (result, records) => confirmed(result, input, records),
        });
        saved = true;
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
      reportStageFailure(error, context.signal, diagnostic);
      return "failed";
    }
  };
}
