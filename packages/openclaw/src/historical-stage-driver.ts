import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { plainData } from "@efpiva/observational-memory/admission-wire";
import { historicalDescriptor } from "@efpiva/observational-memory/historical-source-input";
import { scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { HistoricalCommitResult, HistoricalDescriptor, HistoricalObserverInput, HistoricalReflectorInput, MemoryRecord } from "@efpiva/observational-memory/runtime-store";
import type { MemoryView } from "@efpiva/observational-memory/stage-candidate";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import { HISTORICAL_SELECTION_PROFILE, selectHistoricalBatchFields } from "./host/source-prepare.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import type { createNativeStageWorkers } from "./workers.ts";
import { canonicalScope, equal, live, notConfigured, publishStage, refuse, reportStageFailure, sameScope } from "./stage-publication.ts";
import type { StageDriverDiagnostic } from "./stage-publication.ts";

const provenance = Object.freeze({ kind: "historical_snapshot", acceptance: "acceptance_unknown" } as const);
function confirmed(result: HistoricalCommitResult, input: HistoricalObserverInput | HistoricalReflectorInput, records: readonly MemoryRecord[]): boolean {
  const cursor = "entries" in input ? { stage: "observer", nextOrdinal: input.endOrdinal, fragment: null }
    : { stage: "reflector", after: input.observations.at(-1)!.header.coordinate };
  return result.stageRevision === (BigInt(input.expectedStageRevision) + 1n).toString()
    && equal(result.cursor, cursor) && equal(result.recordIds, records.map(r => r.id));
}

/** Import-bound finite work injected into the existing service, not a scheduler or importer. */
export function createHistoricalStageDriver(options: {
  readonly descriptor: HistoricalDescriptor;
  readonly binding: Pick<NativeBinding, "inspectJson" | "prepareSourceFields" | "runtimeStore">;
  readonly workers: Pick<ReturnType<typeof createNativeStageWorkers>, "runStage">;
  readonly diagnostic: (code: StageDriverDiagnostic) => void;
  readonly telemetry?: TelemetryObserver;
}): (context: ServiceDriveContext) => Promise<WorkOutcome> {
  const value = plainData(options.descriptor, ["scope", "importId", "sourceFormat", "snapshotDigest", "expectedEventCount", "expectedEncodedBytes"]);
  const descriptor = historicalDescriptor(value, runtimeScope(value.scope));
  const selection = { inspectJson: options.binding.inspectJson.bind(options.binding), prepareSourceFields: options.binding.prepareSourceFields.bind(options.binding) };
  const commitObserver = options.binding.runtimeStore.commitHistoricalObserver.bind(options.binding.runtimeStore);
  const commitReflector = options.binding.runtimeStore.commitHistoricalReflector.bind(options.binding.runtimeStore);
  const runStage = options.workers.runStage.bind(options.workers), diagnostic = options.diagnostic;
  return async context => {
    try {
      const refresh = () => {
        live(context.signal);
        const dispatch = context.refresh();
        if (!sameScope(descriptor.scope, context.dispatch.scope) || !sameScope(descriptor.scope, dispatch.scope)
          || !sameScope(descriptor.scope, context.access.scope)) refuse("OM_STAGE_PREPARATION_REFUSED");
        return dispatch;
      };
      const firstWake = refresh().wake;
      const historical = context.access.forHistoricalImport(descriptor);
      const bound = canonicalScope(descriptor.scope);
      let saved = false;
      const observer = await historical.prepareObserver();
      if (observer) {
        if (!equal(observer.descriptor, historical.descriptor)) refuse("OM_STAGE_PREPARATION_REFUSED");
        const selected = await selectHistoricalBatchFields(selection, { profile: HISTORICAL_SELECTION_PROFILE, scope: descriptor.scope, input: observer });
        if (selected.status !== "selected_fields") refuse("OM_STAGE_PREPARATION_REFUSED");
        await publishStage({ context, runStage, telemetry: options.telemetry,
          request: { stage: "observer", scope: bound, provenance, classificationMode: "not_configured", orientation: [], maxOutputBytes: 2 * 1024 * 1024,
            sources: observer.entries.map((e, i) => ({ fields: selected.sources[i], scope: bound, source: e.source, classification: notConfigured })) },
          createPolicy: manifest => historical.createStagePolicy(manifest),
          commit: (databasePath, batchId, records) => commitObserver({ databasePath, scope: descriptor.scope, input: observer, batchId, records,
            dispositions: observer.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })) }),
          confirmed: (result, records) => confirmed(result, observer, records),
        });
        saved = true;
      }
      refresh();
      const reflector = await historical.prepareReflector();
      if (reflector) {
        if (!equal(reflector.descriptor, historical.descriptor)) refuse("OM_STAGE_PREPARATION_REFUSED");
        const observations: MemoryView[] = reflector.observations.map(({ header, record }) => ({ scope: bound, id: header.id,
          recordKind: "observation", text: record.text, contentDigest: header.payloadDigest, sourceTime: record.metadata.sourceTime,
          eventTime: record.metadata.eventTime, importance: record.metadata.importance, classification: record.metadata.admittedClassification }));
        await publishStage({ context, runStage, telemetry: options.telemetry,
          request: { stage: "reflector", scope: bound, provenance, classificationMode: "not_configured", observations, orientation: [], maxOutputBytes: 2 * 1024 * 1024 },
          createPolicy: manifest => historical.createStagePolicy(manifest),
          commit: (databasePath, batchId, records) => commitReflector({ databasePath, scope: descriptor.scope, input: reflector, batchId, records }),
          confirmed: (result, records) => confirmed(result, reflector, records),
        });
        saved = true;
      }
      if (saved) return "yield";
      return refresh().wake === firstWake ? "caught_up" : "yield";
    } catch (error) {
      reportStageFailure(error, context.signal, diagnostic);
      return "failed";
    }
  };
}
