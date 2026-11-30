import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { types } from "node:util";
import { counter, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import { historicalDescriptor } from "@efpiva/observational-memory/historical-source-input";
import { backfillBoundary, captureRuntimeRequest, memoryOwnerBinding } from "@efpiva/observational-memory/runtime-store-wire";
import type { HistoricalDescriptor, HistoricalImportStatus, HistoricalInputEntry, RuntimeResult, RuntimeStore, MemoryOwnerBinding, BackfillBoundary, BackfillImportBinding } from "@efpiva/observational-memory/runtime-store";
import type { HistoricalAppendChunk, HistoryPrefixExtent } from "./history-correspondence.ts";
import { consumeInitialHistorySnapshotAcquisition, historyAcquisitionBinding, historySnapshotPreparationFailure } from "./history-intake.ts";
import type { InitialHistorySnapshotAcquisition, NativeHistoryContainerBinding } from "./history-intake.ts";
import { historicalSourceTimestamp } from "./historical-timestamp.ts";

/** Internal dependencies only. This module never registers a route or grants access. */
type IntakeStore = Pick<RuntimeStore, "readBackfillBoundary" | "readBackfillImport" | "bindBackfillImport" | "appendHistoricalEntries" | "sealHistoricalImport">;
export interface HistoryIntakeStorageRequest {
  readonly databasePath: string;
  /** Exact native metadata obtained on the accepted capture handle. Not authority. */
  readonly ownerBinding: MemoryOwnerBinding;
  readonly boundary: BackfillBoundary;
  /** Optional prior selection assertions. Null on first lazy preparation. */
  readonly expected: HistoricalDescriptor | null;
  /** Original preparation's extent, or null until lazy first preparation/lookup.
   * endOrdinalExclusive/boundaryEntryId/prefixEncodedBytes freeze the cut. retained*
   * diagnose the original full read, not the durable source identity; only an internally
   * validated reacquisition can supply different read diagnostics. */
  readonly extent: HistoryPrefixExtent | null;
}
type PreparedRequest = HistoryIntakeStorageRequest & { readonly expected: HistoricalDescriptor; readonly extent: HistoryPrefixExtent };
type IntakeOperation = "lookup" | "validate_snapshot" | "begin" | "verify_prefix" | "append" | "seal";
export interface HistoryIntakeStorageBinding extends HistoryIntakeStorageRequest {
  readonly source: NativeHistoryContainerBinding;
  readonly operation: IntakeOperation;
  readonly range: Readonly<{ startOrdinal: string; eventCount: number; encodedBytes: number }> | null;
}
/** REQUIRED private SessionAccess dependency, with no production implementation/default.
 * Renew the exact operation-specific destination/integrity authorization, durable installed
 * intake binding (or exact first-boundary expectation before its first bind), source
 * window/boundary/scope/config and physical DATABASE identity before
 * every call. validate_snapshot supervises acquisition and full prepared-chunk integrity
 * checking under this exact source/destination binding (not a general body-tool grant).
 * verify_prefix and seal can hydrate stored historical bodies inside the store;
 * neither is metadata-only permission. guard must supervise the callback through actual
 * issued-call settlement and recheck before release. assertLive is a SYNCHRONOUS current
 * lifecycle/config fence, including immediately before issue. Do not race local aborts
 * against this promise, lend foreground/model authority, or treat errors as rollback.
 */
export interface HistoryIntakeStorageCapability {
  assertLive(binding: HistoryIntakeStorageBinding): void;
  checkCurrent(binding: HistoryIntakeStorageBinding): Promise<void>;
  guard<T>(binding: HistoryIntakeStorageBinding, effect: () => Promise<T>): Promise<T>;
}
export interface ConfirmedHistoricalIntake {
  readonly status: "sealed";
  readonly metadata: HistoricalImportStatus;
}
const unavailable = (error?: unknown): never => { throw historySnapshotPreparationFailure(error, "OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE") ?? Error("OM_HISTORY_INTAKE_STORAGE_UNAVAILABLE"); };
function equal(a: unknown, b: unknown): void { if (JSON.stringify(a) !== JSON.stringify(b)) unavailable(); }
function ownExtent(value: unknown): HistoryPrefixExtent {
  const e = plainData(value, ["endOrdinalExclusive", "boundaryEntryId", "prefixEncodedBytes", "retainedEventCount", "retainedEncodedBytes"]);
  for (const k of ["endOrdinalExclusive", "prefixEncodedBytes", "retainedEventCount", "retainedEncodedBytes"]) {
    if (typeof e[k] !== "number" || !Number.isSafeInteger(e[k]) || (e[k] as number) < 0) unavailable();
  }
  return Object.freeze({ endOrdinalExclusive: e.endOrdinalExclusive as number, boundaryEntryId: text(e.boundaryEntryId, 4096),
    prefixEncodedBytes: e.prefixEncodedBytes as number, retainedEventCount: e.retainedEventCount as number, retainedEncodedBytes: e.retainedEncodedBytes as number });
}
function checkReadLimits(extent: HistoryPrefixExtent, source: NativeHistoryContainerBinding): void {
  if (extent.retainedEventCount <= extent.endOrdinalExclusive || extent.retainedEventCount > source.limits.maxEvents
    || extent.retainedEncodedBytes <= extent.prefixEncodedBytes || extent.retainedEncodedBytes > source.limits.maxEncodedBytes) unavailable();
}
function array(value: unknown, max: number): readonly unknown[] {
  if (!Array.isArray(value) || types.isProxy(value) || value.length > max || Reflect.ownKeys(value).length !== value.length + 1) return unavailable();
  return value;
}
function member(values: readonly unknown[], i: number): unknown {
  const d = Object.getOwnPropertyDescriptor(values, String(i));
  if (!d || !("value" in d) || !d.enumerable) return unavailable();
  return d.value;
}

/** Own and validate every chunk before the first mutation. Hash per-entry raw strings with
 * LF framing; never encode/concatenate a second full source, or retain parsed event bodies.
 * The native codec also owns/validates metadata and the <=16 / 2MiB command bounds.
 */
function ownChunks(value: unknown, request: PreparedRequest, storedCount: number, storedBytes: number,
  source: NativeHistoryContainerBinding, kind: "original" | "reacquired"): readonly HistoricalAppendChunk[] {
  const s = plainData(value, ["status", "extent", "descriptor", "chunks"]);
  if (s.status !== "prepared") return unavailable();
  equal(historicalDescriptor(s.descriptor, request.expected.scope), request.expected);
  const extent = ownExtent(s.extent);
  checkReadLimits(extent, source);
  if (kind === "original") equal(extent, request.extent);
  else for (const k of ["endOrdinalExclusive", "boundaryEntryId", "prefixEncodedBytes"] as const) {
    if (extent[k] !== request.extent[k]) return unavailable();
  }
  const groups = array(s.chunks, Number(request.expected.expectedEventCount));
  const result: HistoricalAppendChunk[] = [], seen = new Set<string>(), hash = createHash("sha256");
  let count = 0, bytes = 0, prefixBytes = 0, previous: string | null = null;
  for (let i = 0; i < groups.length; ++i) {
    const group = plainData(member(groups, i), ["startOrdinal", "entries"]);
    if (counter(group.startOrdinal, "100000") !== String(count)) return unavailable();
    const values = array(group.entries, 16);
    // Reuse the actual wire validator on bounded chunks, not a second entry codec.
    const entries = captureRuntimeRequest("append_historical_entries", { databasePath: request.databasePath,
      scope: request.expected.scope, descriptor: request.expected, startOrdinal: group.startOrdinal,
      entries: Array.from({ length: values.length }, (_, j) => member(values, j)) }).command.entries as readonly HistoricalInputEntry[];
    for (const entry of entries) {
      if (Buffer.byteLength(entry.rawJson) > source.limits.maxEventBytes) return unavailable();
      const raw = JSON.parse(entry.rawJson) as Record<string, unknown>;
      if (!raw || typeof raw !== "object" || Array.isArray(raw) || raw.id !== entry.native.entryId || seen.has(entry.native.entryId)) return unavailable();
      const header = raw.type === "session";
      if (header ? count !== 0 || raw.id !== request.expected.scope.sessionId || entry.native.parentEntryId !== null
        : raw.parentId !== previous || raw.parentId !== entry.native.parentEntryId) return unavailable();
      equal(historicalSourceTimestamp(raw.timestamp), entry.native.timestamp);
      seen.add(entry.native.entryId); if (!header) previous = entry.native.entryId;
      const size = Buffer.byteLength(entry.rawJson) + 1;
      ++count; bytes += size; if (count <= storedCount) prefixBytes += size;
      if (bytes > Number(request.expected.expectedEncodedBytes)) return unavailable();
      hash.update(entry.rawJson, "utf8").update("\n");
    }
    result.push(Object.freeze({ startOrdinal: group.startOrdinal as string, entries }));
  }
  if (String(count) !== request.expected.expectedEventCount || String(bytes) !== request.expected.expectedEncodedBytes
    || hash.digest("hex") !== request.expected.snapshotDigest || prefixBytes !== storedBytes) return unavailable();
  return Object.freeze(result);
}

/** One invocation: fresh status -> optional lazy acquisition -> duplicate-verify saved
 * prefix -> append suffix -> native seal -> exact metadata readback. No retry, locks,
 * durable control state, model work, accepted-turn/coverage/readiness claim or body return.
 * Errors may follow an issued effect; a later AUTHORIZED invocation reconciles the store.
 */
export async function storeInitialHistorySnapshot(input: HistoryIntakeStorageRequest, acquire: InitialHistorySnapshotAcquisition,
  store: IntakeStore, capability: HistoryIntakeStorageCapability): Promise<ConfirmedHistoricalIntake> {
  try {
    const r = plainData(input, ["databasePath", "ownerBinding", "boundary", "expected", "extent"]), source = historyAcquisitionBinding(acquire);
    const databasePath = text(r.databasePath, 4096);
    if (!isAbsolute(databasePath) || databasePath.includes("\0")) return unavailable();
    // Reuse the internal native-command codec to own all metadata before the first await.
    const ownerBinding = memoryOwnerBinding(r.ownerBinding, source.captureScope);
    const boundary = backfillBoundary(r.boundary, source.historicalScope, ownerBinding);
    equal(boundary.captureScope, source.captureScope); equal(boundary.target, source.boundary.target);
    if (boundary.recordedRevision !== source.boundary.recordedRevision || boundary.captureFormat !== source.boundary.captureFormat
      || boundary.window !== ownerBinding.activeWindow || source.windowId !== boundary.window || boundary.importId !== source.importId) return unavailable();
    let request: HistoryIntakeStorageRequest = Object.freeze({ databasePath, ownerBinding, boundary,
      expected: r.expected === null ? null : historicalDescriptor(r.expected, source.historicalScope), extent: r.extent === null ? null : ownExtent(r.extent) });
    if ((request.expected === null) !== (request.extent === null)) return unavailable();
    function prepare(expected: HistoricalDescriptor, extent: HistoryPrefixExtent): PreparedRequest {
      if (expected.importId !== source.importId || expected.sourceFormat !== source.sourceFormat || extent.boundaryEntryId !== source.boundary.target.admission.anchor.entryId
        || String(extent.endOrdinalExclusive) !== expected.expectedEventCount || String(extent.prefixEncodedBytes) !== expected.expectedEncodedBytes) return unavailable();
      checkReadLimits(extent, source);
      if (request.expected) equal(expected, request.expected);
      if (request.extent) equal(extent, request.extent);
      return Object.freeze({ databasePath, ownerBinding, boundary, expected, extent });
    }
    if (!capability || typeof capability.assertLive !== "function" || typeof capability.checkCurrent !== "function" || typeof capability.guard !== "function") return unavailable();
    const live = capability.assertLive.bind(capability), check = capability.checkCurrent.bind(capability), guard = capability.guard.bind(capability);
    const lookup = store.readBackfillImport.bind(store), bind = store.bindBackfillImport.bind(store),
      append = store.appendHistoricalEntries.bind(store), seal = store.sealHistoricalImport.bind(store);
    const scoped = Object.freeze({ databasePath, scope: source.historicalScope }), owned = Object.freeze({ ...scoped, expected: ownerBinding });
    const binding = (operation: IntakeOperation, range: HistoryIntakeStorageBinding["range"] = null): HistoryIntakeStorageBinding =>
      Object.freeze({ ...request, source, operation, range });
    async function run<T>(b: HistoryIntakeStorageBinding, effect: () => Promise<T>): Promise<T> {
      live(b); await check(b); live(b);
      const issued: { open: boolean; attempts: number; pending?: Promise<T> } = { open: true, attempts: 0 };
      let failed = false, failure: unknown;
      try {
        await guard(b, () => {
          if (!issued.open || ++issued.attempts !== 1) return unavailable();
          live(b); // Last synchronous config/lifecycle fence immediately before issue.
          issued.pending = (async () => effect())();
          // Observe immediately even if an erroneous guard abandons its callback early.
          void issued.pending.catch(() => {});
          return issued.pending;
        });
      } catch (error) { failed = true; failure = error; }
      finally { issued.open = false; }
      let result: T | undefined;
      try { if (issued.pending) result = await issued.pending; } catch (error) { failed = true; failure = error; }
      if (failed || issued.attempts !== 1 || !issued.pending) return unavailable(failure);
      live(b); await check(b); live(b);
      return result as T;
    }
    function ok<T>(reply: RuntimeResult<T>): T {
      if (reply.status !== "ok") return unavailable();
      for (const k of scopeKeys) if (reply.scope[k] !== source.historicalScope[k]) return unavailable();
      return reply.result;
    }
    async function status(): Promise<BackfillImportBinding | null> {
      const association = ok(await run(binding("lookup"), () => lookup(owned)));
      if (association) {
        equal(association.boundary, boundary);
        const extent = { endOrdinalExclusive: Number(association.prefix.endOrdinalExclusive), boundaryEntryId: association.prefix.boundaryEntryId,
          prefixEncodedBytes: Number(association.prefix.prefixEncodedBytes), retainedEventCount: Number(association.originalRead.retainedEventCount), retainedEncodedBytes: Number(association.originalRead.retainedEncodedBytes) };
        request = prepare(association.storage.descriptor, extent);
      }
      return association;
    }
    const initial = await status();
    // Absence is not a boundary proof. Verify the exact existing owner/window before acquisition.
    if (!initial) equal(ok(await run(binding("lookup"), () => store.readBackfillBoundary(owned))), boundary);
    const confirmed = (metadata: HistoricalImportStatus): ConfirmedHistoricalIntake => {
      live(binding("lookup")); // Fence again after the nested status/authority awaits unwrap.
      if (!request.expected || !metadata.sealed || metadata.storedEventCount !== request.expected.expectedEventCount || metadata.storedEncodedBytes !== request.expected.expectedEncodedBytes) return unavailable();
      return Object.freeze({ status: "sealed", metadata });
    };
    if (initial?.storage.sealed) return confirmed(initial.storage); // No acquisition, model or writes.
    let savedCount = Number(initial?.storage.storedEventCount ?? "0"), savedBytes = Number(initial?.storage.storedEncodedBytes ?? "0");
    // Capture/validate synchronously at acquisition delivery, before another authority await.
    let acquisitionKind: "original" | "reacquired" | undefined;
    const chunks = await run(binding("validate_snapshot"), () => consumeInitialHistorySnapshotAcquisition(acquire).then(({ snapshot, kind }) => {
      acquisitionKind = kind;
      const s = plainData(snapshot, ["status", "extent", "descriptor", "chunks"]);
      if (!request.expected) request = prepare(historicalDescriptor(s.descriptor, source.historicalScope), ownExtent(s.extent));
      return ownChunks(snapshot, request as PreparedRequest, savedCount, savedBytes, source, kind);
    }));
    if (!request.expected || !request.extent) return unavailable();
    const expected = request.expected, extent = request.extent, described = Object.freeze({ ...scoped, descriptor: expected });
    if (!initial) {
      const associated = ok(await run(binding("begin"), () => bind({ ...owned, boundary, descriptor: expected,
        prefix: { endOrdinalExclusive: String(extent.endOrdinalExclusive), boundaryEntryId: extent.boundaryEntryId, prefixEncodedBytes: String(extent.prefixEncodedBytes) },
        originalRead: { retainedEventCount: String(extent.retainedEventCount), retainedEncodedBytes: String(extent.retainedEncodedBytes) } })));
      equal(associated.binding.boundary, boundary); equal(associated.binding.storage.descriptor, expected);
      equal(associated.binding.prefix, { endOrdinalExclusive: String(extent.endOrdinalExclusive), boundaryEntryId: extent.boundaryEntryId, prefixEncodedBytes: String(extent.prefixEncodedBytes) });
      // A concurrent successful first binder owns the original diagnostics. Only a
      // freshly authorized read may revalidate the same prefix with a newer suffix.
      const original = associated.binding.originalRead;
      if (acquisitionKind !== "reacquired") equal(original, { retainedEventCount: String(extent.retainedEventCount), retainedEncodedBytes: String(extent.retainedEncodedBytes) });
      request = Object.freeze({ ...request, extent: Object.freeze({ ...extent,
        retainedEventCount: Number(original.retainedEventCount), retainedEncodedBytes: Number(original.retainedEncodedBytes) }) });
      const saved = await status();
      if (!saved) return unavailable();
      if (saved.storage.sealed) return confirmed(saved.storage);
      savedCount = Number(saved.storage.storedEventCount); savedBytes = Number(saved.storage.storedEncodedBytes);
      const storedPrefixBytes = chunks.flatMap(g => g.entries).slice(0, savedCount).reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0);
      if (storedPrefixBytes !== savedBytes) return unavailable();
    }
    async function send(group: HistoricalAppendChunk, from: number, to: number, duplicate: boolean): Promise<void> {
      if (from === to) return;
      const entries = Object.freeze(group.entries.slice(from, to)), startOrdinal = String(Number(group.startOrdinal) + from);
      const range = Object.freeze({ startOrdinal, eventCount: entries.length, encodedBytes: entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson), 0) });
      const receipt = ok(await run(binding(duplicate ? "verify_prefix" : "append", range), () => append({ ...described, startOrdinal, entries })));
      if (receipt.outcome !== (duplicate ? "duplicate" : "stored")) return unavailable();
    }
    // All saved bytes must compare equal in the store BEFORE any new suffix effect.
    for (const group of chunks) await send(group, 0, Math.max(0, Math.min(group.entries.length, savedCount - Number(group.startOrdinal))), true);
    for (const group of chunks) await send(group, Math.max(0, Math.min(group.entries.length, savedCount - Number(group.startOrdinal))), group.entries.length, false);
    if (ok(await run(binding("seal"), () => seal(described))).outcome !== "stored") return unavailable();
    const sealed = await status();
    if (!sealed) return unavailable();
    return confirmed(sealed.storage);
  } catch (error) { return unavailable(error); } // No source/path/policy/error-body exposure or rollback claim.
}
