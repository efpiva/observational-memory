import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { CandidateSource } from "@efpiva/observational-memory/stage-candidate";
import type { HistoricalFragmentInput, HistoricalFragmentPlan } from "@efpiva/observational-memory/historical-fragment";
import { historicalFragmentInput } from "@efpiva/observational-memory/historical-fragment-wire";
import type { SourceFields } from "@efpiva/observational-memory/source-prepare";
import { selectHistoricalEntryFields, HISTORICAL_SELECTION_PROFILE } from "./source-prepare.ts";
import { createHash } from "node:crypto";
import { plainData } from "@efpiva/observational-memory/admission-wire";
import { historicalDescriptor, historicalObserverInput, historicalReflectorInput } from "@efpiva/observational-memory/historical-source-input";
import { captureRuntimeRequest, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { HistoricalDescriptor, HistoricalEntryPage, HistoricalHeaderPage, HistoricalImportStatus, HistoricalObserverInput, HistoricalRecord, HistoricalReflectorInput, HistoricalSourceHeaderPage, HistoricalStageProgress, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { InputManifest, PolicyBoundary, PolicyScope } from "@efpiva/observational-memory/policy/types";

import { supportedHistoricalSourceFormat } from "./historical-source-profile.ts";

const BYTES = 2 * 1024 * 1024;
const nc = Object.freeze({ kind: "not_configured" } as const);
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const refuse = (): never => { throw new Error("OM_HISTORICAL_ACCESS_REFUSED"); };
type ObserverBinding = Pick<NativeBinding, "inspectJson" | "prepareSourceFields" | "planHistoricalFragments" | "renderHistoricalFragment">;
export type HistoricalObserverWork = Readonly<{ kind: "whole"; input: HistoricalObserverInput; sources: readonly CandidateSource[] }>
  | Readonly<{ kind: "fragment"; input: HistoricalFragmentInput; sources: readonly CandidateSource[] }>;
export interface HistoricalScopeAccess {
  readonly descriptor: HistoricalDescriptor;
  prepareObserver(): Promise<HistoricalObserverInput | null>;
  prepareObserverWork(binding: ObserverBinding): Promise<HistoricalObserverWork | null>;
  prepareReflector(): Promise<HistoricalReflectorInput | null>;
  createStagePolicy(manifest: InputManifest): PolicyBoundary;
}
/** Internal dependencies only. SessionAccess retains all lifecycle and authority ownership. */
export interface HistoricalAccessDependencies {
  readonly scope: RuntimeScope;
  readonly bound: PolicyScope;
  readonly databasePath: string;
  readonly store: Pick<RuntimeStore, "readHistoricalImportStatus" | "readHistoricalStageProgress" | "readHistoricalSourceHeaders" | "readHistoricalEntriesBound" | "readHistoricalRecordHeaders" | "readHistoricalRecordBody" | "readHistoricalFragmentPlan">;
  live(): void;
  current(): Promise<void>;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  manifest(value: InputManifest): InputManifest;
  boundary(mode: "historical_source" | "historical_record" | "historical_stage", manifest: InputManifest, check: () => Promise<void>): PolicyBoundary;
}

export function createHistoricalScopeAccess(value: HistoricalDescriptor, deps: HistoricalAccessDependencies): HistoricalScopeAccess {
  deps.live();
  const descriptor = historicalDescriptor(value, deps.scope);
  if (!supportedHistoricalSourceFormat(descriptor.sourceFormat)) return refuse();
  const digest = createHash("sha256").update("om-historical-container-v1\0").update(JSON.stringify(descriptor)).digest("hex");
  const container = deps.manifest([{ kind: "read", id: `historical-import:${descriptor.importId}`, scope: deps.bound, contentDigest: digest, classification: nc }]);
  const request = Object.freeze({ databasePath: deps.databasePath, scope: deps.scope, descriptor });
  // One current prepared page, not an import catalog, work queue or authorization registry.
  let prepared: Readonly<{ inventory: InputManifest; integrity: InputManifest }> | null = null;
  async function read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: Record<string, unknown>, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    const raw = await effect();
    // Own and validate the result inside the guard, before post-effect authority awaits.
    const r = plainData(raw, ["wireVersion", "status", "scope", "result", "code"], ["scope", "result", "code"]);
    const reply = validateRuntimeReply(JSON.stringify(r.status === "ok" ? { ...r, operation } : r), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
    return reply.result as T;
  }
  async function check() {
    await deps.current(); deps.live();
    const args = { databasePath: deps.databasePath, scope: deps.scope, importId: descriptor.importId };
    const status = await read<HistoricalImportStatus | null>("read_historical_import_status", args, () => deps.store.readHistoricalImportStatus(args));
    if (!status?.sealed || !same(status.descriptor, descriptor)) return refuse();
    await deps.current(); deps.live();
  }
  async function guard<T>(mode: "historical_source" | "historical_record", manifest: InputManifest, effect: () => Promise<T>): Promise<T> {
    const boundary = deps.boundary(mode, manifest, check);
    try {
      const result = await boundary.guard({ action: mode === "historical_source" ? "source_access" : "record_access", manifest }, effect);
      if (result.status !== "allowed") return refuse();
      deps.live(); return result.value;
    } finally { boundary.dispose(); }
  }
  const eventManifest = (page: HistoricalSourceHeaderPage) => deps.manifest(page.headers.map(h => ({ kind: "source", id: h.source.entryId, scope: deps.bound, contentDigest: h.source.contentDigest, classification: nc })));
  const recordManifest = (body: HistoricalRecord) => deps.manifest([{ kind: "observation", id: body.header.id, scope: deps.bound, contentDigest: body.header.payloadDigest, classification: body.record.metadata.admittedClassification }]);
  return Object.freeze({ descriptor,
    prepareObserver: () => deps.supervise(async () => {
      prepared = null;
      const progressArgs = { ...request, stage: "observer" as const };
      const progress = await guard("historical_source", container, () => read<HistoricalStageProgress>("read_historical_stage_progress", progressArgs, () => deps.store.readHistoricalStageProgress(progressArgs)));
      if (progress.cursor.stage !== "observer" || progress.cursor.fragment !== null) return refuse();
      const startOrdinal = progress.cursor.nextOrdinal;
      if (startOrdinal === descriptor.expectedEventCount) return null;
      const headerArgs = { ...request, startOrdinal, limit: 16, maxBytes: BYTES };
      const page = await guard("historical_source", container, () => read<HistoricalSourceHeaderPage>("read_historical_source_headers", headerArgs, () => deps.store.readHistoricalSourceHeaders(headerArgs)));
      if (!page.headers.length) return refuse();
      const inventory = eventManifest(page), manifest = deps.manifest([...container, ...inventory]);
      const bodyArgs = { ...request, headers: page.headers, maxBytes: BYTES };
      const bodies = await guard("historical_source", manifest, () => read<HistoricalEntryPage>("read_historical_entries_bound", bodyArgs, () => deps.store.readHistoricalEntriesBound(bodyArgs)));
      const input = historicalObserverInput({ descriptor, expectedStageRevision: progress.revision, startOrdinal, endOrdinal: page.nextOrdinal,
        entries: bodies.entries, limit: page.headers.length, maxBytes: BYTES }, deps.scope);
      deps.live(); prepared = Object.freeze({ inventory, integrity: manifest }); return input;
    }),
    prepareObserverWork: (binding: ObserverBinding) => deps.supervise(async () => {
      prepared = null;
      const progressArgs = { ...request, stage: "observer" as const };
      const progress = await guard("historical_source", container, () => read<HistoricalStageProgress>("read_historical_stage_progress", progressArgs, () => deps.store.readHistoricalStageProgress(progressArgs)));
      if (progress.cursor.stage !== "observer") return refuse();
      const { nextOrdinal: startOrdinal, fragment } = progress.cursor;
      if (startOrdinal === descriptor.expectedEventCount) return null;
      const headerArgs = { ...request, startOrdinal, limit: fragment ? 1 : 16, maxBytes: BYTES };
      const page = await guard("historical_source", container, () => read<HistoricalSourceHeaderPage>("read_historical_source_headers", headerArgs, () => deps.store.readHistoricalSourceHeaders(headerArgs)));
      if (!page.headers.length) return refuse();
      const manifest = deps.manifest([...container, ...eventManifest(page)]);
      const bodyArgs = { ...request, headers: page.headers, maxBytes: BYTES };
      const bodies = await guard("historical_source", manifest, () => read<HistoricalEntryPage>("read_historical_entries_bound", bodyArgs, () => deps.store.readHistoricalEntriesBound(bodyArgs)));
      const selected: SourceFields[] = [];
      let paths = 0, oversized = false;
      for (const entry of bodies.entries) {
        const selection = await selectHistoricalEntryFields(binding, { scope: deps.scope, descriptor, entry });
        if (selection.status !== "selected_fields" || selection.sources.length !== 1) return refuse();
        const fields = selection.sources[0];
        const added = fields.objectPaths.length + fields.valuePaths.length + fields.excludedPaths.length;
        if (paths + added > 512) {
          if (!selected.length) return refuse();
          break;
        }
        if (!fragment) {
          const fit = await binding.prepareSourceFields({ sources: [...selected, fields], maxOutputBytes: 65536 });
          if (fit.status !== "ok") {
            if (fit.code !== "CANNOT_FIT") return refuse();
            if (selected.length) break;
            oversized = true;
            selected.push(fields); // First supported entry needs a persisted fragment plan.
            break;
          }
        }
        selected.push(fields); paths += added;
      }
      if (!selected.length) return refuse();
      if (!fragment && !oversized) {
          const entries = bodies.entries.slice(0, selected.length);
          const input = historicalObserverInput({ descriptor, expectedStageRevision: progress.revision, startOrdinal,
            endOrdinal: (BigInt(startOrdinal) + BigInt(entries.length)).toString(), entries, limit: entries.length, maxBytes: BYTES }, deps.scope);
          const sources = Object.freeze(entries.map((e, i) => Object.freeze({ fields: selected[i], source: e.source, scope: deps.bound, classification: nc })));
          const inventory = deps.manifest(sources.map(s => ({ kind: "source", id: s.source.entryId, scope: s.scope, contentDigest: s.source.contentDigest, classification: nc })));
          await deps.current(); deps.live();
          prepared = Object.freeze({ inventory, integrity: deps.manifest([...container, ...inventory]) });
          return Object.freeze({ kind: "whole" as const, input, sources });
      }
      const entry = bodies.entries[0], selection = selected[0];
      const anchors = [["type"], ["id"], ["parentId"], ["timestamp"], ["customType"], ["message", "role"], ["message", "timestamp"], ["message", "toolCallId"], ["message", "toolName"]];
      let plan: HistoricalFragmentPlan;
      let contextPaths = selection.valuePaths.filter(p => anchors.some(a => same(a, p)));
      if (fragment) {
        const planArgs = { ...request, ordinal: startOrdinal };
        const stored = await guard("historical_source", container, () => read<HistoricalFragmentPlan | null>("read_historical_fragment_plan", planArgs, () => deps.store.readHistoricalFragmentPlan(planArgs)));
        if (!stored || stored.manifestDigest !== fragment.manifestDigest || BigInt(fragment.nextFragment) >= BigInt(stored.fragments.length)) return refuse();
        plan = stored;
        contextPaths = plan.manifest.contextFieldIndices.map(i => plan.manifest.fields[Number(i)].path);
      } else {
        const planned = await binding.planHistoricalFragments({ scope: deps.scope, descriptor, entry, selection, selectionProfile: HISTORICAL_SELECTION_PROFILE, contextPaths });
        if (planned.status !== "ok") return refuse();
        plan = planned.result;
      }
      const fragmentIndex = fragment?.nextFragment ?? "0";
      const rendered = await binding.renderHistoricalFragment({ scope: deps.scope, descriptor, entry, selection, selectionProfile: HISTORICAL_SELECTION_PROFILE, contextPaths, plan, fragmentIndex });
      if (rendered.status !== "ok") return refuse();
      const reference = Object.freeze({ entryId: plan.fragments[Number(fragmentIndex)].fragmentId, contentDigest: rendered.result.bodyDigest,
        timestamp: entry.source.timestamp, parentEntryId: null, sequence: null });
      const fields: SourceFields = Object.freeze({ sourceId: reference.entryId, capturedJson: '{"fragment":' + rendered.result.body + '}',
        objectPaths: Object.freeze([Object.freeze([])]), valuePaths: Object.freeze([Object.freeze(["fragment"])]), excludedPaths: Object.freeze([]) });
      const sources = Object.freeze([Object.freeze({ fields, source: reference, scope: deps.bound, classification: nc })]);
      const inventory = deps.manifest([{ kind: "source", id: reference.entryId, scope: deps.bound, contentDigest: reference.contentDigest, classification: nc }]);
      const input = historicalFragmentInput({ descriptor, expectedStageRevision: progress.revision, entry, plan, fragmentIndex }, deps.scope);
      await deps.current(); deps.live();
      prepared = Object.freeze({ inventory, integrity: deps.manifest([...container, ...eventManifest({ ...page, headers: page.headers.slice(0, 1) })]) });
      return Object.freeze({ kind: "fragment" as const, input, sources });
    }),
    prepareReflector: () => deps.supervise(async () => {
      prepared = null;
      const cutArgs = { ...request, kind: "observation" as const, cut: null, after: null, limit: 1 };
      const first = await guard("historical_record", container, () => read<HistoricalHeaderPage>("read_historical_record_headers", cutArgs, () => deps.store.readHistoricalRecordHeaders(cutArgs)));
      const cut = first.cut;
      const headerArgs = { ...request, kind: "observation" as const, cut, after: cut.reflectedAfter, limit: 64 };
      const page = await guard("historical_record", container, () => read<HistoricalHeaderPage>("read_historical_record_headers", headerArgs, () => deps.store.readHistoricalRecordHeaders(headerArgs)));
      if (page.eligibleObserverRevision !== first.eligibleObserverRevision) return refuse();
      if (!page.headers.length) return null;
      const observations: HistoricalRecord[] = [];
      let input: HistoricalReflectorInput | undefined;
      let textBytes = 0;
      for (const header of page.headers) {
        if (BigInt(header.coordinate.stageRevision) > BigInt(page.eligibleObserverRevision)) break;
        const manifest = deps.manifest([...container, { kind: "observation", id: header.id, scope: deps.bound, contentDigest: header.payloadDigest, classification: nc }]);
        const bodyArgs = { ...request, cut, header };
        const body = await guard("historical_record", manifest, () => read<HistoricalRecord>("read_historical_record_body", bodyArgs, () => deps.store.readHistoricalRecordBody(bodyArgs)));
        // Headers intentionally contain no labels. Never lower a body's saved labels.
        if (body.record.metadata.admittedClassification.kind !== "not_configured" || body.record.metadata.proposedClassification.kind !== "not_configured") return refuse();
        const addedTextBytes = Buffer.byteLength(body.record.text);
        if (textBytes + addedTextBytes > 65536) {
          if (!observations.length) return refuse();
          break;
        }
        try {
          input = historicalReflectorInput({ descriptor, expectedStageRevision: cut.reflectorRevision, after: cut.reflectedAfter,
            upperObserverRevision: cut.observerRevision, observations: [...observations, body], limit: observations.length + 1, maxBytes: BYTES }, deps.scope);
        } catch {
          // Body correspondence was already checked separately. Only aggregate fit can fail here.
          if (!observations.length) return refuse();
          break;
        }
        observations.push(body); textBytes += addedTextBytes;
      }
      if (!input) return null;
      deps.live(); prepared = Object.freeze({ inventory: deps.manifest(input.observations.flatMap(o => recordManifest(o))), integrity: container }); return input;
    }),
    createStagePolicy(value: InputManifest) {
      deps.live(); const inventory = deps.manifest(value);
      if (!prepared || !same(inventory, prepared.inventory)) return refuse();
      const integrity = prepared.integrity;
      return deps.boundary("historical_stage", inventory, async () => {
        // Capture this unit's independent integrity grants, never the next preparation's tuple.
        await guard("historical_source", integrity, async () => undefined);
      });
    },
  });
}
