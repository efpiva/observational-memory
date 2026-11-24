import { types } from "node:util";
import { createHash } from "node:crypto";
import { admissionDescriptor, counter, id, optionalId, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import type { AdmissionDescriptor } from "@efpiva/observational-memory/admission-wire";
import type { CapturedTurn, RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { historicalEntry, historicalDescriptor } from "@efpiva/observational-memory/historical-source-input";
import type { HistoricalDescriptor } from "@efpiva/observational-memory/historical-source-input";
import type { HistoricalEntryPage, HistoricalInputEntry } from "@efpiva/observational-memory/runtime-store";
import type { EvidenceTimestamp } from "@efpiva/observational-memory/recording-wire";
import { HISTORICAL_RETAINED_SOURCE_FORMAT, supportedHistoricalSourceFormat } from "./historical-source-profile.ts";
import { decodeSourceEvent, MAX_CAPTURED_EVENT_BYTES, SOURCE_EVENT_PROFILE } from "./source-event.ts";

/** Post-read ceilings, not bounds on the public reader's materialization. */
export interface HistoryIntakeLimits { readonly maxEvents: number; readonly maxEncodedBytes: number; readonly maxEventBytes: number }
export const HISTORY_INTAKE_LIMITS: HistoryIntakeLimits = Object.freeze({ maxEvents: 100_000, maxEncodedBytes: 256 * 1024 * 1024,
  maxEventBytes: MAX_CAPTURED_EVENT_BYTES });
export type HistoryCorrespondenceCode = "INVALID_DATA" | "LIMIT_EXCEEDED" | "INVALID_CHAIN" | "UNSUPPORTED_SOURCE" | "ANCHOR_MISSING" | "ANCHOR_MISMATCH";
export type HistoryCorrespondenceResult = { readonly status: "ok"; readonly extent: HistoryPrefixExtent }
  | { readonly status: "refused"; readonly code: HistoryCorrespondenceCode };
export interface HistoryPrefixExtent {
  /** Snapshot ordinal and exclusive end of the prefix starting at ordinal zero. Not a native sequence. */
  readonly endOrdinalExclusive: number;
  readonly boundaryEntryId: string;
  /** Canonical public-reader JSON plus one local LF per event, including any header. */
  readonly prefixEncodedBytes: number;
  readonly retainedEventCount: number;
  readonly retainedEncodedBytes: number;
}
export interface HistoryCorrespondenceRequest {
  readonly events: readonly unknown[];
  readonly scope: Readonly<RuntimeScope>;
  readonly target: Readonly<AdmissionDescriptor>;
  /** Complete first message from the durably saved delivery, not a text projection. */
  readonly firstDeliveredMessage: unknown;
  /** Callers may lower, never raise, the post-read ceilings. */
  readonly limits?: Partial<HistoryIntakeLimits>;
}
class Refusal extends Error {
  readonly code: HistoryCorrespondenceCode;
  constructor(code: HistoryCorrespondenceCode) { super(code); this.code = code; }
}
function refuse(code: HistoryCorrespondenceCode): never { throw new Refusal(code); }
type Data = Record<string, unknown>;
function object(value: unknown): Data {
  if (!value || typeof value !== "object" || Array.isArray(value)) return refuse("INVALID_DATA");
  return value as Data;
}

/** Lossless JSON values only. Object-key order alone is insignificant. No hooks or omission. */
function canonical(value: unknown, maximum: number): string {
  let bytes = 0, nodes = 0;
  const ancestors = new Set<object>();
  const token = (s: string) => {
    bytes += Buffer.byteLength(s);
    if (bytes > maximum) refuse("LIMIT_EXCEEDED");
    return s;
  };
  function encode(v: unknown, depth: number): string {
    if (++nodes > 200_000 || depth > 128) return refuse("LIMIT_EXCEEDED");
    if (v === null || typeof v === "boolean") return token(JSON.stringify(v));
    if (typeof v === "number") {
      if (!Number.isFinite(v) || Object.is(v, -0) || (Number.isInteger(v) && !Number.isSafeInteger(v))) return refuse("INVALID_DATA");
      return token(JSON.stringify(v));
    }
    if (typeof v === "string") {
      if (v.length > maximum) return refuse("LIMIT_EXCEEDED");
      if (!v.isWellFormed()) return refuse("INVALID_DATA");
      return token(JSON.stringify(v));
    }
    if (!v || typeof v !== "object" || types.isProxy(v) || ancestors.has(v)) return refuse("INVALID_DATA");
    const array = Array.isArray(v), proto = Object.getPrototypeOf(v), keys = Reflect.ownKeys(v);
    if (proto !== null && proto !== (array ? Array.prototype : Object.prototype)) return refuse("INVALID_DATA");
    if (keys.length > 200_001) return refuse("LIMIT_EXCEEDED");
    const member = (key: string) => {
      const d = Object.getOwnPropertyDescriptor(v, key);
      if (!d || !("value" in d) || !d.enumerable) return refuse("INVALID_DATA");
      return encode(d.value, depth + 1);
    };
    ancestors.add(v);
    let encoded: string;
    if (array) {
      if (keys.length !== v.length + 1) return refuse("INVALID_DATA");
      token("[]");
      const values: string[] = [];
      for (let i = 0; i < v.length; ++i) { if (i) token(","); values.push(member(String(i))); }
      encoded = `[${values.join(",")}]`;
    } else {
      token("{}");
      for (const key of keys) {
        if (typeof key !== "string" || !key.isWellFormed()) return refuse("INVALID_DATA");
        if (key.length > maximum) return refuse("LIMIT_EXCEEDED");
      }
      encoded = `{${(keys as string[]).sort().map((key, i) => {
        token(`${i ? "," : ""}${JSON.stringify(key)}:`);
        return `${JSON.stringify(key)}:${member(key)}`;
      }).join(",")}}`;
    }
    ancestors.delete(v);
    return encoded;
  }
  return encode(value, 0);
}

const TREE = ["type", "id", "parentId", "timestamp"];
const FIELDS: Record<string, string[]> = {
  message: ["message"], compaction: ["firstKeptEntryId", "summary", "tokensBefore", "details", "fromHook"],
  // A generated summary is retained evidence, not a command to follow its fromId.
  branch_summary: ["fromId", "summary", "details", "fromHook"],
  custom_message: ["customType", "content", "display", "excludeFromContext", "details"],
  thinking_level_change: ["thinkingLevel"], model_change: ["provider", "modelId"],
  label: ["targetId", "label"], session_info: ["name"],
};
function validateEvent(event: Data, json: string): void {
  const kind = event.type;
  if (typeof kind !== "string" || !Object.hasOwn(FIELDS, kind)) return refuse("UNSUPPORTED_SOURCE");
  // Closed control envelope. Message bodies/metadata remain complete opaque JSON.
  const allowed = [...TREE, ...FIELDS[kind]];
  if (Object.keys(event).some(k => !allowed.includes(k))) return refuse("UNSUPPORTED_SOURCE");
  if (kind === "message" && object(event.message).role === "custom") {
    const notice = plainData(event.message, ["role", "customType", "content", "display", "timestamp", "idempotencyKey", "excludeFromContext", "details", "__openclaw"],
      ["timestamp", "idempotencyKey", "excludeFromContext", "details", "__openclaw"]);
    if (!["openclaw.system-note", "openclaw.context-compaction"].includes(notice.customType as string)
      || typeof notice.content !== "string" || typeof notice.display !== "boolean"
      || (Object.hasOwn(notice, "excludeFromContext") && typeof notice.excludeFromContext !== "boolean")) return refuse("UNSUPPORTED_SOURCE");
    return;
  }
  const decoded = decodeSourceEvent(SOURCE_EVENT_PROFILE, json);
  if (decoded.status === "cannot_fit") return refuse("LIMIT_EXCEEDED");
  if (decoded.status !== "decoded") return refuse("UNSUPPORTED_SOURCE");
}

/** Pure initial-cut mapping over already-owned inputs. Validates the entire returned inventory,
 * including the live suffix. Notices and generated summaries remain in the extent; this does
 * not select model fields, assign dispositions, prove coverage or authorize persistence/access.
 * The header is optional, only at ordinal zero, and is never the first entry's parent.
 */
function traverseInitialHistory(request: HistoryCorrespondenceRequest, prefix?: (json: string, ordinal: number) => void): HistoryPrefixExtent {
    const limits = { ...HISTORY_INTAKE_LIMITS, ...request.limits };
    for (const key of Object.keys(HISTORY_INTAKE_LIMITS) as (keyof typeof limits)[]) {
      if (!Number.isSafeInteger(limits[key]) || limits[key] < 1 || limits[key] > HISTORY_INTAKE_LIMITS[key]) refuse("INVALID_DATA");
    }
    const events = request.events;
    if (!Array.isArray(events) || types.isProxy(events)) return refuse("INVALID_DATA");
    if (events.length > limits.maxEvents) return refuse("LIMIT_EXCEEDED");
    const scope = plainData(request.scope, scopeKeys);
    for (const key of scopeKeys) scope[key] = key === "nativeGeneration" ? optionalId(scope[key]) : id(scope[key]);
    const target = admissionDescriptor(request.target, scope);
    const firstJson = canonical(request.firstDeliveredMessage, limits.maxEventBytes);
    if (object(request.firstDeliveredMessage).role !== target.admission.role) return refuse("ANCHOR_MISMATCH");
    const seen = new Set<string>();
    let previous: string | null = null, total = 0, boundary = -1, prefixBytes = 0;
    for (let ordinal = 0; ordinal < events.length; ++ordinal) {
      const item = Object.getOwnPropertyDescriptor(events, String(ordinal));
      if (!item || !("value" in item) || !item.enumerable) return refuse("INVALID_DATA");
      const json = canonical(item.value, limits.maxEventBytes), event = object(item.value);
      const bytes = Buffer.byteLength(json) + 1;
      total += bytes;
      if (total > limits.maxEncodedBytes) return refuse("LIMIT_EXCEEDED");
      const entryId = id(event.id);
      if (seen.has(entryId)) return refuse("INVALID_CHAIN");
      seen.add(entryId);
      if (event.type === "session") {
        if (ordinal !== 0 || (event.version !== 3 && event.version !== 4)) return refuse("UNSUPPORTED_SOURCE");
        const header = plainData(event, ["type", "version", "id", "timestamp", "cwd"], ["timestamp"]);
        if (header.id !== scope.sessionId) return refuse("ANCHOR_MISMATCH");
        text(header.cwd, limits.maxEventBytes, false);
      } else {
        // Missing parentId is not an implicit root. Raw parent is not an effective parent.
        if (!Object.hasOwn(event, "parentId") || event.parentId !== previous) return refuse("INVALID_CHAIN");
        if (event.parentId !== null) id(event.parentId);
        validateEvent(event, json);
        previous = entryId;
      }
      if (Object.hasOwn(event, "timestamp") && typeof event.timestamp !== "string"
        && !(typeof event.timestamp === "number" && Number.isSafeInteger(event.timestamp))) return refuse("INVALID_DATA");
      if (entryId === target.admission.anchor.entryId) {
        if (event.type !== "message" || object(event.message).role !== target.admission.role
          || canonical(event.message, limits.maxEventBytes) !== firstJson) return refuse("ANCHOR_MISMATCH");
        boundary = ordinal;
        prefixBytes = total - bytes;
      }
      if (boundary < 0) prefix?.(json, ordinal);
    }
    if (boundary < 0) return refuse("ANCHOR_MISSING");
    return Object.freeze({ endOrdinalExclusive: boundary,
      boundaryEntryId: target.admission.anchor.entryId, prefixEncodedBytes: prefixBytes,
      retainedEventCount: events.length, retainedEncodedBytes: total });
}

/** Lightweight mapping only: does not retain the validated event representations. */
export function matchInitialHistoryBoundary(request: HistoryCorrespondenceRequest): HistoryCorrespondenceResult {
  try {
    return Object.freeze({ status: "ok", extent: traverseInitialHistory(request) });
  } catch (error) {
    return Object.freeze({ status: "refused", code: error instanceof Refusal ? error.code : "INVALID_DATA" });
  }
}

export interface InitialHistorySnapshotRequest extends Omit<HistoryCorrespondenceRequest, "scope"> {
  readonly captureScope: Readonly<RuntimeScope>;
  readonly historicalScope: Readonly<RuntimeScope>;
  readonly importId: string;
}
/** Fields for one existing append command, without database access or authority. */
export interface HistoricalAppendChunk {
  readonly startOrdinal: string;
  readonly entries: readonly HistoricalInputEntry[];
}
export type InitialHistorySnapshotResult = { readonly status: "prepared"; readonly extent: HistoryPrefixExtent;
  readonly descriptor: HistoricalDescriptor; readonly chunks: readonly HistoricalAppendChunk[] }
  | { readonly status: "refused"; readonly code: HistoryCorrespondenceCode };

function sourceTimestamp(value: unknown): EvidenceTimestamp {
  let millis: number | undefined;
  if (typeof value === "number" && Number.isSafeInteger(value)) millis = value;
  else if (typeof value === "string") {
    // UTC calendar spelling only, with at most millisecond precision. Round-trip
    // validation rejects rolled-over dates rather than guessing another source time.
    const iso = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,3}))?Z$/.exec(value);
    if (iso) {
      const parsed = Date.parse(value);
      if (Number.isFinite(parsed) && new Date(parsed).toISOString() === `${iso[1]}.${(iso[2] ?? "").padEnd(3, "0")}Z`) millis = parsed;
    }
  }
  return Object.freeze(millis === undefined ? { kind: "unknown" } : { kind: "unix_millis", value: String(millis) });
}

/** Pure post-read capture, not native acquisition or resource qualification. Captures
 * canonical public-reader JSON, not original file byte spelling. Nothing is returned
 * until the entire inventory, including the suffix, validates. Prepared protected data
 * is not a sealed import, examination/completion evidence, coverage or authorization.
 */
export function prepareInitialHistorySnapshot(request: InitialHistorySnapshotRequest): InitialHistorySnapshotResult {
  try {
    const captureScope = ownedScope(request.captureScope), historicalScope = ownedScope(request.historicalScope);
    for (const k of scopeKeys) if (k !== "nativeGeneration" && captureScope[k] !== historicalScope[k]) refuse("ANCHOR_MISMATCH");
    const importId = id(request.importId), hash = createHash("sha256");
    const groups: { startOrdinal: string; entries: HistoricalInputEntry[] }[] = [];
    let groupBytes = 0;
    const extent = traverseInitialHistory({ ...request, scope: captureScope }, (rawJson, ordinal) => {
      // Metadata is derived from the exact string already validated by the shared
      // traversal, never from a second serialization of the mutable reader object.
      const raw = object(JSON.parse(rawJson));
      const native = Object.freeze({ entryId: raw.id as string,
        parentEntryId: raw.type === "session" ? null : raw.parentId as string | null, timestamp: sourceTimestamp(raw.timestamp) });
      const bytes = Buffer.byteLength(rawJson);
      let group = groups.at(-1);
      if (!group || group.entries.length === 16 || groupBytes + bytes > 2 * 1024 * 1024) {
        group = { startOrdinal: String(ordinal), entries: [] }; groups.push(group); groupBytes = 0;
      }
      group.entries.push(Object.freeze({ rawJson, native })); groupBytes += bytes;
      hash.update(rawJson, "utf8").update("\n");
    });
    const descriptor = historicalDescriptor({ scope: historicalScope, importId, sourceFormat: HISTORICAL_RETAINED_SOURCE_FORMAT,
      snapshotDigest: hash.digest("hex"), expectedEventCount: String(extent.endOrdinalExclusive),
      expectedEncodedBytes: String(extent.prefixEncodedBytes) }, historicalScope);
    const chunks = Object.freeze(groups.map(g => Object.freeze({ startOrdinal: g.startOrdinal, entries: Object.freeze(g.entries) })));
    return Object.freeze({ status: "prepared", extent, descriptor, chunks });
  } catch (error) {
    return Object.freeze({ status: "refused", code: error instanceof Refusal ? error.code : "INVALID_DATA" });
  }
}

/** One complete bound historical body read, not a whole-snapshot search budget. */
export const DELAYED_OVERLAP_LIMITS = Object.freeze({ maxEntries: 16, maxEncodedBytes: 2 * 1024 * 1024,
  maxDeliveryBytes: 4 * 1024 * 1024, maxDeliveryMessages: 4096 });
export interface DelayedHistoryOverlapRequest {
  readonly captureScope: Readonly<RuntimeScope>;
  readonly capture: Readonly<CapturedTurn>;
  /** Independent protected source binding. Never fill its generation from the capture. */
  readonly historicalScope: Readonly<RuntimeScope>;
  readonly descriptor: Readonly<HistoricalDescriptor>;
  /** Previously verified sealed entries from a validated endpoint lookup, including every
   * intervening event. The page carries its own descriptor for stale-binding checks. */
  readonly interval: Readonly<HistoricalEntryPage>;
}
export interface DelayedHistoryOverlapCandidate {
  readonly captureScope: Readonly<RuntimeScope>;
  readonly recordedRevision: string;
  readonly target: Readonly<AdmissionDescriptor>;
  readonly descriptor: Readonly<HistoricalDescriptor>;
  readonly startOrdinal: string;
  readonly endOrdinalExclusive: string;
}
export type DelayedHistoryOverlapResult = { readonly status: "candidate"; readonly interval: DelayedHistoryOverlapCandidate }
  | { readonly status: "refused"; readonly code: HistoryCorrespondenceCode };
function ownedScope(value: unknown): RuntimeScope {
  const s = plainData(value, scopeKeys);
  for (const k of scopeKeys) s[k] = k === "nativeGeneration" ? optionalId(s[k]) : id(s[k]);
  return Object.freeze({ ...s }) as unknown as RuntimeScope;
}

function freezeJson(value: unknown): void {
  if (value !== null && typeof value === "object") {
    for (const child of Object.values(value)) freezeJson(child);
    Object.freeze(value);
  }
}

/** Internal protected-data ownership, not a read grant. Verify the complete saved byte
 * container before deriving any first message. Shared by intake and delayed overlap. */
export function ownHistoryCapturedTurn(value: Readonly<CapturedTurn>, scope: Readonly<RuntimeScope>): {
  readonly capture: Readonly<CapturedTurn>; readonly messages: readonly unknown[];
} {
  const captured = plainData(value, ["recordedRevision", "target", "captureFormat", "messagesJson"]);
  const recordedRevision = counter(captured.recordedRevision, "9223372036854775807", true);
  const target = admissionDescriptor(captured.target, ownedScope(scope) as unknown as Data);
  if (captured.captureFormat !== "delivered-messages-json-v1") refuse("INVALID_DATA");
  const messagesJson = text(captured.messagesJson, DELAYED_OVERLAP_LIMITS.maxDeliveryBytes);
  // Hash the exact saved spelling, before parsing or canonical comparison.
  if (createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex") !== target.deliveredMessagesDigest.value) refuse("ANCHOR_MISMATCH");
  const messages: unknown = JSON.parse(messagesJson);
  if (!Array.isArray(messages) || !messages.length) refuse("INVALID_DATA");
  if (messages.length > DELAYED_OVERLAP_LIMITS.maxDeliveryMessages) refuse("LIMIT_EXCEEDED");
  canonical(messages, DELAYED_OVERLAP_LIMITS.maxDeliveryBytes);
  if (object(messages[0]).role !== target.admission.role) refuse("ANCHOR_MISMATCH");
  freezeJson(messages); freezeJson(target);
  return Object.freeze({ capture: Object.freeze({ recordedRevision, target, captureFormat: "delivered-messages-json-v1", messagesJson }), messages });
}

/** Pure complete-interval correspondence only. Preconditions: the descriptor names the
 * already verified sealed initial prefix, and the lookup uses the sealed store's
 * UNIQUE(scope, import_id, native_entry_id) plus the validated intake chain. A supplied
 * slice cannot prove global endpoint uniqueness, sealing or the snapshot digest.
 *
 * A candidate proves neither historical examination nor accepted-source coverage. It is
 * not a persisted disposition, scheduling decision, permission or cross-generation handoff.
 * Any refusal, including missing/incomplete input, is not proof that a capture is new.
 */
export function matchDelayedHistoryOverlap(request: DelayedHistoryOverlapRequest): DelayedHistoryOverlapResult {
  try {
    const captureScope = ownedScope(request.captureScope), historicalScope = ownedScope(request.historicalScope);
    // Compare the exact eight owner fields while retaining both full source scopes.
    for (const k of scopeKeys) if (k !== "nativeGeneration" && captureScope[k] !== historicalScope[k]) refuse("ANCHOR_MISMATCH");
    const descriptor = historicalDescriptor(request.descriptor, historicalScope);
    if (!supportedHistoricalSourceFormat(descriptor.sourceFormat)) refuse("UNSUPPORTED_SOURCE");
    const page = plainData(request.interval, ["descriptor", "entries", "nextOrdinal"]);
    if (canonical(historicalDescriptor(page.descriptor, historicalScope), 32768) !== canonical(descriptor, 32768)) refuse("ANCHOR_MISMATCH");
    const { capture: { recordedRevision, target }, messages } = ownHistoryCapturedTurn(request.capture, captureScope);
    const es = page.entries;
    if (!Array.isArray(es) || types.isProxy(es)) refuse("INVALID_DATA");
    if (es.length > DELAYED_OVERLAP_LIMITS.maxEntries) refuse("LIMIT_EXCEEDED");
    if (!es.length) refuse("ANCHOR_MISSING");
    let total = 0, start = "", firstEntryId = "", previous: string | null = null;
    const seen = new Set<string>(), bodies: unknown[] = [];
    for (let i = 0; i < es.length; ++i) {
      const item = Object.getOwnPropertyDescriptor(es, String(i));
      if (!item || !("value" in item) || !item.enumerable) refuse("INVALID_DATA");
      // Existing validator binds ordinal, descriptor-derived source ID, raw body digest,
      // origin and native/source metadata. No snapshot rehydration or digest invention.
      const e = historicalEntry(item.value, descriptor);
      total += Buffer.byteLength(e.rawJson);
      if (total > DELAYED_OVERLAP_LIMITS.maxEncodedBytes) refuse("LIMIT_EXCEEDED");
      if (i === 0) { start = e.ordinal; firstEntryId = e.native.entryId; }
      if (e.ordinal !== String(BigInt(start) + BigInt(i)) || seen.has(e.native.entryId)) refuse("INVALID_CHAIN");
      seen.add(e.native.entryId);
      const raw: unknown = JSON.parse(e.rawJson), json = canonical(raw, MAX_CAPTURED_EVENT_BYTES), event = object(raw);
      if (event.id !== e.native.entryId || event.parentId !== e.native.parentEntryId) refuse("INVALID_CHAIN");
      if (i && event.parentId !== previous) refuse("INVALID_CHAIN");
      previous = e.native.entryId;
      // Never strip a runtime/custom envelope or skip an interleaved non-message entry.
      if (event.type !== "message" || !["user", "assistant", "toolResult"].includes(object(event.message).role as string)) refuse("UNSUPPORTED_SOURCE");
      validateEvent(event, json);
      const message = object(event.message);
      if (message.role === "user") {
        // Pinned UserMessage host projections are not direct native user turns,
        // even when both saved arrays contain exactly the same marked body.
        if (Object.hasOwn(message, "synthetic")) {
          if (message.synthetic !== true) refuse("INVALID_DATA");
          refuse("UNSUPPORTED_SOURCE");
        }
        for (const key of ["runtimeContextCarrier", "runtimeContextCarrierRetained"]) {
          if (Object.hasOwn(message, key) && typeof message[key] !== "boolean") refuse("INVALID_DATA");
          if (message[key] === true) refuse("UNSUPPORTED_SOURCE");
        }
        if (Object.hasOwn(message, "runtimeContext")) {
          const context = plainData(message.runtimeContext, ["retained"], ["retained"]);
          if (Object.hasOwn(context, "retained") && typeof context.retained !== "boolean") refuse("INVALID_DATA");
          refuse("UNSUPPORTED_SOURCE");
        }
      }
      bodies.push(event.message);
    }
    const endOrdinalExclusive = String(BigInt(start) + BigInt(es.length));
    if (page.nextOrdinal !== endOrdinalExclusive) refuse("INVALID_CHAIN");
    if (firstEntryId !== target.admission.anchor.entryId || previous !== target.terminal.entryId) refuse("ANCHOR_MISSING");
    if (bodies.length !== messages.length || canonical(bodies, DELAYED_OVERLAP_LIMITS.maxDeliveryBytes) !== canonical(messages, DELAYED_OVERLAP_LIMITS.maxDeliveryBytes)) refuse("ANCHOR_MISMATCH");
    return Object.freeze({ status: "candidate", interval: Object.freeze({ captureScope, recordedRevision, target, descriptor,
      startOrdinal: start, endOrdinalExclusive }) });
  } catch (error) {
    return Object.freeze({ status: "refused", code: error instanceof Refusal ? error.code : "INVALID_DATA" });
  }
}
