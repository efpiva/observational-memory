import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { CandidateSource } from "@efpiva/observational-memory/stage-candidate";
import type { SourceFields } from "@efpiva/observational-memory/source-prepare";
import type { HistoricalFragmentInput, HistoricalFragmentPlan } from "@efpiva/observational-memory/historical-fragment";
import { historicalFragmentInput, historicalFragmentPlan } from "@efpiva/observational-memory/historical-fragment-wire";
import { historicalObserverInput, historicalObserverPage } from "@efpiva/observational-memory/historical-source-input";
import type { HistoricalObserverInput, HistoricalStageProgress, InstalledHistoricalDisposition } from "@efpiva/observational-memory/runtime-store";
import type { PolicyScope } from "@efpiva/observational-memory/policy/types";
import { counter, plainData, scopeKeys } from "@efpiva/observational-memory/admission-wire";
import { scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { timestamp } from "@efpiva/observational-memory/recording-wire";
import { selectHistoricalEntryFields, selectInstalledHistoricalEntryFields, HISTORICAL_SELECTION_PROFILE } from "./source-prepare.ts";

export type ObserverPreparationBinding = Pick<NativeBinding, "inspectJson" | "prepareSourceFields" | "planHistoricalFragments" | "renderHistoricalFragment">;
type WholeUnit<K extends "whole" | "exclusions_only"> = Readonly<{ kind: K; input: HistoricalObserverInput; sources: readonly CandidateSource[]; dispositions: readonly InstalledHistoricalDisposition[] }>;
/** Inputs and proposed dispositions, never examination receipts. Whole/fragment
 * commits still require the caller's clean worker execution and policy admission. */
export type HistoricalObserverUnit = WholeUnit<"whole"> | WholeUnit<"exclusions_only">
  | Readonly<{ kind: "fragment"; input: HistoricalFragmentInput; sources: readonly CandidateSource[] }>;
export type HistoricalUnitResult = HistoricalObserverUnit | Readonly<{ kind: "cannot_fit" }> | Readonly<{ kind: "refused" }>;
const HARD_SOURCE_ENVELOPE_BYTES = 65536;
const nc = Object.freeze({ kind: "not_configured" } as const);
const anchors = [["type"], ["id"], ["parentId"], ["timestamp"], ["customType"], ["message", "role"], ["message", "timestamp"], ["message", "toolCallId"], ["message", "toolName"]];
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const failure = (kind: "cannot_fit" | "refused"): HistoricalUnitResult => kind === "cannot_fit" ? Object.freeze({ kind }) : Object.freeze({ kind });
type Resume = Readonly<{ plan: HistoricalFragmentPlan; index: string }>;

/** Preparation only, for an already authorized contiguous page. No DB, host,
 * pilot-progress, policy, model or checkpoint effects. Both historical origins
 * use this algorithm; only installed work proposes exclusions and a frozen profile. */
export async function prepareHistoricalObserverUnit(binding: ObserverPreparationBinding, request: {
  readonly input: HistoricalObserverInput; readonly bound: PolicyScope;
  readonly resume: Resume | null;
  readonly installed?: Readonly<{ cutoffUnixMillis: string | null; batchMaxTokens: number }>;
}): Promise<HistoricalUnitResult> {
  let input: HistoricalObserverInput, resume: Resume | null, installed: typeof request.installed, bound: PolicyScope;
  try {
    input = historicalObserverPage(request.input, request.input.descriptor.scope);
    const claimedScope = plainData(request.bound, scopeKeys, ["nativeGeneration"]);
    const capturedScope = runtimeScope({ ...claimedScope, nativeGeneration: claimedScope.nativeGeneration ?? null });
    if (!same(capturedScope, input.descriptor.scope)) return failure("refused");
    // Preserve the caller's validated policy tuple representation and key order.
    bound = Object.freeze({ ...request.bound });
    installed = request.installed && Object.freeze({ ...request.installed });
    if (installed) {
      if (!Number.isSafeInteger(installed.batchMaxTokens) || installed.batchMaxTokens <= 0) return failure("refused");
      if (installed.cutoffUnixMillis !== null) timestamp({ kind: "unix_millis", value: installed.cutoffUnixMillis });
    }
    resume = request.resume === null ? null : Object.freeze({ plan: historicalFragmentPlan(request.resume.plan, input.descriptor.scope), index: counter(request.resume.index, "1023") });
    if (resume && (!same(resume.plan.manifest.descriptor, input.descriptor) || resume.plan.manifest.parent.ordinal !== input.startOrdinal
      || BigInt(resume.index) >= BigInt(resume.plan.fragments.length))) return failure("refused");
  } catch { return failure("refused"); }
  const { descriptor } = input, scope = descriptor.scope;
  const selected: SourceFields[] = [], sources: CandidateSource[] = [], dispositions: InstalledHistoricalDisposition[] = [];
  let paths = 0;
  const prefix = (): HistoricalObserverUnit => {
    const entries = input.entries.slice(0, dispositions.length);
    const bounded = historicalObserverInput({ ...input, entries, endOrdinal: (BigInt(input.startOrdinal) + BigInt(entries.length)).toString(), limit: entries.length }, scope);
    return Object.freeze({ kind: sources.length ? "whole" : "exclusions_only", input: bounded, sources: Object.freeze(sources), dispositions: Object.freeze(dispositions) });
  };
  for (const entry of input.entries) {
    const selection = installed
      ? await selectInstalledHistoricalEntryFields(binding, { scope, descriptor, entry, cutoffUnixMillis: installed.cutoffUnixMillis })
      : await selectHistoricalEntryFields(binding, { scope, descriptor, entry });
    if (selection.status === "proposed_exclusion") {
      if (resume) return failure("refused");
      dispositions.push(Object.freeze({ ordinal: entry.ordinal, disposition: Object.freeze({ kind: "excluded", reason: selection.reason }) }));
      continue;
    }
    if (selection.status !== "selected_fields" || selection.sources.length !== 1) {
      return installed && dispositions.length ? prefix() : failure("refused");
    }
    const fields = selection.sources[0], added = fields.objectPaths.length + fields.valuePaths.length + fields.excludedPaths.length;
    if (paths + added > 512) return dispositions.length ? prefix() : failure("cannot_fit");
    const fit = resume ? null : await binding.prepareSourceFields({ sources: [...selected, fields], maxOutputBytes: HARD_SOURCE_ENVELOPE_BYTES });
    if (!resume && fit?.status === "ok") {
      selected.push(fields); paths += added;
      sources.push(Object.freeze({ fields, source: entry.source, scope: bound, classification: nc }));
      dispositions.push(Object.freeze({ ordinal: entry.ordinal, disposition: Object.freeze({ kind: "examined" }) }));
      // Dispatch after incorporating the whole event reaching/crossing the soft
      // target. Estimate only canonical source bytes, not model fit or usage.
      if (installed && Math.ceil(fit.bodyBytes / 4) >= installed.batchMaxTokens) return prefix();
      continue;
    }
    if (fit?.status === "error" && fit.code !== "CANNOT_FIT") return installed && dispositions.length ? prefix() : failure("refused");
    // Never bundle prior exclusions with a partial event or lose the next entry.
    if (dispositions.length) return prefix();
    let contextPaths = fields.valuePaths.filter(p => anchors.some(a => same(a, p)));
    let plan: HistoricalFragmentPlan;
    if (resume) {
      plan = resume.plan;
      contextPaths = plan.manifest.contextFieldIndices.map(i => plan.manifest.fields[Number(i)].path);
    } else {
      const planned = await binding.planHistoricalFragments({ scope, descriptor, entry, selection: fields, selectionProfile: HISTORICAL_SELECTION_PROFILE, contextPaths,
        ...(installed ? { sourceEnvelopeMaxBytes: String(HARD_SOURCE_ENVELOPE_BYTES) } : {}) });
      if (planned.status !== "ok") return failure(planned.code === "CANNOT_FIT" || planned.code === "TOO_LARGE" ? "cannot_fit" : "refused");
      plan = planned.result;
    }
    const fragmentIndex = resume?.index ?? "0";
    const rendered = await binding.renderHistoricalFragment({ scope, descriptor, entry, selection: fields, selectionProfile: HISTORICAL_SELECTION_PROFILE, contextPaths, plan, fragmentIndex });
    if (rendered.status !== "ok") return failure(rendered.code === "CANNOT_FIT" ? "cannot_fit" : "refused");
    const reference = Object.freeze({ entryId: plan.fragments[Number(fragmentIndex)].fragmentId, contentDigest: rendered.result.bodyDigest, timestamp: entry.source.timestamp, parentEntryId: null, sequence: null });
    const fragmentFields: SourceFields = Object.freeze({ sourceId: reference.entryId, capturedJson: '{"fragment":' + rendered.result.body + '}',
      objectPaths: Object.freeze([Object.freeze([])]), valuePaths: Object.freeze([Object.freeze(["fragment"])]), excludedPaths: Object.freeze([]) });
    if (installed) {
      // Saved fragments are indivisible dispatch units. The soft target cannot
      // refuse or repartition them; validate their actual hard representation fit.
      const final = await binding.prepareSourceFields({ sources: [fragmentFields], maxOutputBytes: HARD_SOURCE_ENVELOPE_BYTES });
      if (final.status !== "ok") return failure(final.code === "CANNOT_FIT" ? "cannot_fit" : "refused");
    }
    return Object.freeze({ kind: "fragment", input: historicalFragmentInput({ descriptor, expectedStageRevision: input.expectedStageRevision, entry, plan, fragmentIndex }, scope),
      sources: Object.freeze([Object.freeze({ fields: fragmentFields, source: reference, scope: bound, classification: nc })]) });
  }
  return dispositions.length ? prefix() : failure("refused");
}

/** Installed background entry point. Caller supplies a sealed, descriptor-bound
 * page, saved Observer progress/plan and frozen setup cutoff after current host
 * and policy admission. This function neither obtains nor infers that authority. */
export async function prepareInstalledHistoricalObserverUnit(binding: ObserverPreparationBinding, request: {
  readonly input: HistoricalObserverInput; readonly progress: HistoricalStageProgress; readonly savedPlan: HistoricalFragmentPlan | null;
  readonly cutoffUnixMillis: string | null; readonly batchMaxTokens: number; readonly bound: PolicyScope;
}): Promise<HistoricalUnitResult> {
  try {
    const input = historicalObserverPage(request.input, request.input.descriptor.scope);
    const p = plainData(request.progress, ["stage", "revision", "cursor", "lastBatchId", "lastBatchDigest", "lastResult"]);
    const c = plainData(p.cursor, ["stage", "nextOrdinal", "fragment"]);
    if (p.stage !== "observer" || c.stage !== "observer" || p.revision !== input.expectedStageRevision || c.nextOrdinal !== input.startOrdinal) return failure("refused");
    let resume: Resume | null = null;
    if (c.fragment !== null) {
      const f = plainData(c.fragment, ["manifestDigest", "nextFragment"]);
      if (!request.savedPlan || request.savedPlan.manifestDigest !== f.manifestDigest) return failure("refused");
      resume = { plan: request.savedPlan, index: counter(f.nextFragment, "1023") };
    } else if (request.savedPlan !== null) return failure("refused");
    return await prepareHistoricalObserverUnit(binding, { input, bound: request.bound, resume,
      installed: { cutoffUnixMillis: request.cutoffUnixMillis, batchMaxTokens: request.batchMaxTokens } });
  } catch { return failure("refused"); }
}
