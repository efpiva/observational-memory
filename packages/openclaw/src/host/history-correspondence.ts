import { types } from "node:util";
import { admissionDescriptor, id, optionalId, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import type { AdmissionDescriptor } from "@efpiva/observational-memory/admission-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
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
export function matchInitialHistoryBoundary(request: HistoryCorrespondenceRequest): HistoryCorrespondenceResult {
  try {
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
    }
    if (boundary < 0) return refuse("ANCHOR_MISSING");
    return Object.freeze({ status: "ok", extent: Object.freeze({ endOrdinalExclusive: boundary,
      boundaryEntryId: target.admission.anchor.entryId, prefixEncodedBytes: prefixBytes,
      retainedEventCount: events.length, retainedEncodedBytes: total }) });
  } catch (error) {
    return Object.freeze({ status: "refused", code: error instanceof Refusal ? error.code : "INVALID_DATA" });
  }
}
