import { scopeKeys } from "@efpiva/observational-memory/admission-wire";
import { backfillBoundary, captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BackfillImportBinding, HistoricalEntryPage, HistoricalStageProgress, MemoryOwnerBinding, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { assertInstalledHistorySetup, createSessionHistoryPolicy, historyHash } from "./session-history-policy.ts";
import { prepareInstalledHistoricalObserverUnit } from "./historical-observer-unit.ts";
import type { HistoricalUnitResult, ObserverPreparationBinding } from "./historical-observer-unit.ts";

export type SessionHistoricalObserverResult = HistoricalUnitResult | Readonly<{ kind: "no_binding" | "not_sealed" | "end" }>;
const refuse = (): never => { throw Error("OM_HISTORY_OBSERVER_UNAVAILABLE"); };
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
const maxBytes = 2 * 1024 * 1024;
/** Trusted service composition only. No caller-selected descriptor or permission.
 * Metadata first; every hydrated event is authorized, even an unselected tail. */
type PreparationInput = {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  batchMaxTokens: number; live(): void; current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void; loadPreparation(): Promise<ObserverPreparationBinding>;
};
export async function prepareSessionHistoricalObserver(input: PreparationInput): Promise<SessionHistoricalObserverResult> {
  return (await prepareSessionHistoricalObserverAuthority(input)).unit;
}
/** Internal prepared proof. Renewal is metadata-only and never rehydrates bodies. */
export async function prepareSessionHistoricalObserverAuthority(input: PreparationInput): Promise<{
  readonly unit: SessionHistoricalObserverResult; readonly sourceAuthorityDigest?: string; readonly expected?: MemoryOwnerBinding;
  readonly integrityManifest?: import("@efpiva/observational-memory/policy/types").InputManifest;
  readonly renew: () => Promise<void>;
}> {
  const empty = (unit: SessionHistoricalObserverResult) => Object.freeze({ unit, renew: async () => { input.live(); refuse(); } });
  const { scope, identity, store } = input, databasePath = identity.databasePath;
  const policy = createSessionHistoryPolicy(input), scoped = Object.freeze({ databasePath, scope });
  const placement = await input.current(); input.live();
  async function current() {
    const now = await input.current(); input.live();
    if (!same(now, placement)) return refuse();
  }
  async function read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    return policy.metadata(`om-installed-observer-${operation}-v1`, args, async () => {
      input.live();
      const raw = await effect(); input.live();
      const result = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
      if (result.status !== "ok" || !("result" in result)) return refuse();
      return result.result as T;
    });
  }
  await current();
  const owner = memoryOwnerBinding(await read("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)), scope);
  const owned = Object.freeze({ ...scoped, expected: owner });
  const association = await read("read_backfill_import", owned, () => store.readBackfillImport(owned));
  await current(); input.live();
  if (!association) return empty(Object.freeze({ kind: "no_binding" }));
  const boundary = backfillBoundary(association.boundary, scope, owner);
  assertInstalledHistorySetup(boundary);
  const descriptor = association.storage.descriptor, historical = descriptor.scope;
  if (historical.nativeGeneration !== null || !scopeKeys.every(k => k === "nativeGeneration" || historical[k] === scope[k])) return refuse();
  async function renewBinding() {
    await current(); input.live();
    const now = await read<BackfillImportBinding | null>("read_backfill_import", owned, () => store.readBackfillImport(owned));
    if (!same(now, association)) return refuse();
    await current(); input.live();
  }
  await renewBinding(); input.live();
  if (!association.storage.sealed) return empty(Object.freeze({ kind: "not_sealed" }));
  if (association.storage.storedEventCount !== descriptor.expectedEventCount || association.storage.storedEncodedBytes !== descriptor.expectedEncodedBytes
    || association.prefix.endOrdinalExclusive !== descriptor.expectedEventCount || association.prefix.prefixEncodedBytes !== descriptor.expectedEncodedBytes) return refuse();
  const described = Object.freeze({ databasePath, scope: historical, descriptor }), expected = Object.freeze({ ...described, expected: owner });
  // Native checked_observer validates owner/window, continuity, exclusions and
  // last-output headers/lineage using bounded metadata, not source raw JSON.
  const progress = await read("read_installed_historical_observer_progress", expected, () => store.readInstalledHistoricalObserverProgress(expected));
  if (progress.stage !== "observer" || progress.cursor.stage !== "observer") return refuse();
  const cursor = progress.cursor;
  async function renew() {
    await renewBinding(); input.live();
    const now = await read<HistoricalStageProgress>("read_installed_historical_observer_progress", expected, () => store.readInstalledHistoricalObserverProgress(expected));
    if (!same(now, progress)) return refuse();
    await current(); input.live();
  }
  await renew(); input.live();
  if (cursor.nextOrdinal === descriptor.expectedEventCount && cursor.fragment === null) return empty(Object.freeze({ kind: "end" }));
  const limit = cursor.fragment ? 1 : 16;
  const headerArgs = Object.freeze({ ...described, startOrdinal: cursor.nextOrdinal, limit, maxBytes });
  const page = await read("read_historical_source_headers", headerArgs, () => store.readHistoricalSourceHeaders(headerArgs));
  await renew(); input.live();
  if (!page.headers.length) return refuse(); // Empty before the sealed end is not completion.
  const historicalPolicy = createSessionHistoryPolicy({ ...input, scope: historical });
  const manifest = Object.freeze([...historicalPolicy.manifest("om-installed-historical-container-v1", { association, owner, progress }),
    ...page.headers.map(header => Object.freeze({ kind: "source" as const, id: header.source.entryId, scope: historicalPolicy.scope,
      contentDigest: header.source.contentDigest, classification: Object.freeze({ kind: "not_configured" as const }) }))]);
  const bodyArgs = Object.freeze({ ...described, headers: page.headers, maxBytes });
  // Rust rematches the entire header inventory before reading any raw_json.
  const bodies = await historicalPolicy.guard({ action: "source_access", manifest }, async () => {
    await renew(); input.live();
    const captured = captureRuntimeRequest("read_historical_entries_bound", bodyArgs);
    const raw = await store.readHistoricalEntriesBound(bodyArgs); input.live();
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation: "read_historical_entries_bound" } : raw), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
    return reply.result as HistoricalEntryPage;
  });
  await renew(); input.live();
  const planArgs = Object.freeze({ ...described, ordinal: cursor.nextOrdinal });
  const savedPlan = cursor.fragment ? await read("read_historical_fragment_plan", planArgs, () => store.readHistoricalFragmentPlan(planArgs)) : null;
  await renew(); input.live();
  const binding = await input.loadPreparation(); input.live();
  await renew(); input.live();
  // The actual packaged pure functions are captured by service composition. Fence
  // each issued call as well as the final result across their await boundaries.
  const fenced: ObserverPreparationBinding = {
    inspectJson(request) { input.live(); return binding.inspectJson(request); },
    prepareSourceFields(request) { input.live(); return binding.prepareSourceFields(request); },
    planHistoricalFragments(request) { input.live(); return binding.planHistoricalFragments(request); },
    renderHistoricalFragment(request) { input.live(); return binding.renderHistoricalFragment(request); },
  };
  const result = await prepareInstalledHistoricalObserverUnit(fenced, { input: { descriptor, expectedStageRevision: progress.revision,
    startOrdinal: cursor.nextOrdinal, endOrdinal: bodies.nextOrdinal, entries: bodies.entries, limit, maxBytes }, progress, savedPlan,
    cutoffUnixMillis: boundary.setup.lookbackCutoffMs, batchMaxTokens: input.batchMaxTokens, bound: historicalPolicy.scope });
  await renew(); input.live();
  if (result.kind !== "whole" && result.kind !== "fragment" && result.kind !== "exclusions_only") return empty(result);
  const selectedCount = result.kind === "fragment" ? 1 : result.input.entries.length;
  const selectedHeaders = page.headers.slice(0, selectedCount);
  const selectedArgs = Object.freeze({ ...headerArgs, limit: selectedCount });
  const sourceAuthorityDigest = historyHash("om-installed-historical-observer-authority-v1", { association, owner, progress, headers: selectedHeaders,
    selected: result.kind !== "fragment" ? { kind: result.kind, startOrdinal: result.input.startOrdinal, endOrdinal: result.input.endOrdinal, dispositions: result.dispositions }
      : { kind: result.kind, parent: result.input.entry.source, plan: result.input.plan.manifestDigest, fragmentIndex: result.input.fragmentIndex, source: result.sources[0].source } });
  // Native commit rehydrates these integrity containers, including excluded whole
  // entries and the fragment parent. They are not worker citations or disclosure.
  const integrityManifest = Object.freeze([...historicalPolicy.manifest("om-installed-historical-commit-container-v1", { association, owner, progress }),
    ...selectedHeaders.map(header => Object.freeze({ kind: "read" as const, id: header.source.entryId, scope: historicalPolicy.scope,
      contentDigest: header.source.contentDigest, classification: Object.freeze({ kind: "not_configured" as const }) }))]);
  return Object.freeze({ unit: result, sourceAuthorityDigest, expected: owner, integrityManifest, async renew() {
    // The caller refreshes managed session/store/config once for this combined
    // guard. These are bounded native integrity/frontier proofs, not body reads.
    input.live();
    const now = await read<BackfillImportBinding | null>("read_backfill_import", owned, () => store.readBackfillImport(owned));
    if (!same(now, association)) return refuse();
    const next = await read<HistoricalStageProgress>("read_installed_historical_observer_progress", expected, () => store.readInstalledHistoricalObserverProgress(expected));
    if (!same(next, progress)) return refuse();
    const headers = await read("read_historical_source_headers", selectedArgs, () => store.readHistoricalSourceHeaders(selectedArgs));
    if (!same(headers.headers, selectedHeaders)) return refuse();
    if (result.kind === "fragment" && savedPlan) {
      const plan = await read("read_historical_fragment_plan", planArgs, () => store.readHistoricalFragmentPlan(planArgs));
      if (!same(plan, savedPlan)) return refuse();
    }
    input.live();
  } });
}
