import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { HistoricalEntry } from "@efpiva/observational-memory/runtime-store";
import type { JsonPath } from "@efpiva/observational-memory/source-json";
import type { SourceFields } from "@efpiva/observational-memory/source-prepare";
import { decodeSourceEvent, SOURCE_EVENT_PROFILE } from "./source-event.ts";
import { HISTORICAL_RETAINED_SOURCE_FORMAT } from "./historical-source-profile.ts";

const MAX = 2 * 1024 * 1024;
const TREE = ["type", "id", "parentId", "timestamp"] as const;
/** Only pinned historical informational forms. No acceptance, replay, summary,
 * checkpoint or filesystem authority is inferred from their recorded fields. */
export function historicalAuxiliary(capture: HistoricalEntry, sourceFormat: string): SourceFields | null {
  let parsed: unknown;
  try { parsed = JSON.parse(capture.rawJson); } catch { return null; }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const candidate = parsed as Record<string, unknown>;
  const nested = candidate.type === "message" && candidate.message !== null && typeof candidate.message === "object"
    && !Array.isArray(candidate.message) && (candidate.message as Record<string, unknown>).role === "custom";
  if (candidate.type !== "session" && candidate.type !== "custom_message" && !nested) return null;
  try {
    const objectPaths: JsonPath[] = [[]], valuePaths: JsonPath[] = [];
    const closed = (v: unknown, keys: readonly string[], optional: readonly string[] = []) => plainData(v, keys, optional);
    const leaves = (o: Record<string, unknown>, path: JsonPath, keys: readonly string[]) => {
      for (const key of keys) if (Object.hasOwn(o, key)) valuePaths.push([...path, key]);
    };
    const identifier = (v: unknown) => text(v, 1024);
    const timestamp = (o: Record<string, unknown>) => {
      if (!Object.hasOwn(o, "timestamp")) return;
      if (typeof o.timestamp === "string") text(o.timestamp, MAX, false);
      else if (typeof o.timestamp !== "number" || !Number.isSafeInteger(o.timestamp)) throw new Error();
    };
    const flags = (o: Record<string, unknown>) => {
      if (typeof o.display !== "boolean" || (Object.hasOwn(o, "excludeFromContext") && typeof o.excludeFromContext !== "boolean")) throw new Error();
    };
    if (candidate.type === "session") {
      const header = closed(candidate, ["type", "version", "id", "timestamp", "cwd"], ["timestamp"]);
      if (sourceFormat === HISTORICAL_RETAINED_SOURCE_FORMAT) {
        if (header.version !== 3 && header.version !== 4) throw new Error();
      } else {
        const decoded = decodeSourceEvent(SOURCE_EVENT_PROFILE, capture.rawJson);
        if (decoded.status !== "decoded" || decoded.envelope.category !== "header") throw new Error();
      }
      if (capture.ordinal !== "0" || capture.native.parentEntryId !== null || header.id !== capture.native.entryId) throw new Error();
      identifier(header.id); timestamp(header); text(header.cwd, MAX, false);
      leaves(header, [], ["type", "version", "id", "timestamp", "cwd"]);
    } else {
      const root = closed(candidate, nested ? [...TREE, "message"] : [...TREE, "customType", "content", "display", "excludeFromContext", "details"],
        nested ? ["timestamp"] : ["timestamp", "excludeFromContext", "details"]);
      identifier(root.id);
      if (root.parentId !== null) identifier(root.parentId);
      timestamp(root);
      if (root.id !== capture.native.entryId || root.parentId !== capture.native.parentEntryId) throw new Error();
      if (!nested) {
        const decoded = decodeSourceEvent(SOURCE_EVENT_PROFILE, capture.rawJson);
        if (decoded.status !== "decoded" || decoded.envelope.category !== "custom" || decoded.envelope.type !== "custom_message") throw new Error();
      }
      leaves(root, [], TREE);
      const notice = nested ? closed(root.message, ["role", "customType", "content", "display", "timestamp", "idempotencyKey", "excludeFromContext", "details", "__openclaw"],
        ["timestamp", "idempotencyKey", "excludeFromContext", "details", "__openclaw"]) : root;
      const path: JsonPath = nested ? ["message"] : [];
      if (nested) objectPaths.push(path);
      const type = notice.customType;
      if (nested ? type !== "openclaw.system-note" && type !== "openclaw.context-compaction"
        : type !== "openclaw.sessions_yield" && type !== "run-failed-before-reply") throw new Error();
      if (type === "openclaw.system-note" && (Object.hasOwn(notice, "details") || Object.hasOwn(notice, "__openclaw"))) throw new Error();
      text(notice.content, MAX, false); flags(notice); timestamp(notice);
      if (Object.hasOwn(notice, "idempotencyKey")) identifier(notice.idempotencyKey);
      leaves(notice, path, nested ? ["role", "customType", "content", "display", "timestamp", "idempotencyKey", "excludeFromContext"]
        : ["customType", "content", "display", "excludeFromContext"]);
      if (Object.hasOwn(notice, "details")) {
        const keys = type === "openclaw.context-compaction" ? ["backend", "itemId", "kind", "runId", "threadId", "turnId"]
          : type === "openclaw.sessions_yield" ? ["source", "message"] : ["runId", "error", "errorKind"];
        const details = closed(notice.details, keys, type === "run-failed-before-reply" ? ["errorKind"] : []);
        for (const key of Object.keys(details)) text(details[key], key === "message" || key === "error" ? MAX : 1024, key !== "message" && key !== "error");
        const p = [...path, "details"]; objectPaths.push(p); leaves(details, p, keys);
      }
      if (Object.hasOwn(notice, "__openclaw")) {
        const metadata = closed(notice.__openclaw, ["runId", "itemId"], ["runId", "itemId"]);
        for (const key of Object.keys(metadata)) identifier(metadata[key]);
        const p = [...path, "__openclaw"]; objectPaths.push(p); leaves(metadata, p, ["runId", "itemId"]);
        if (!Object.keys(metadata).length) valuePaths.push(p);
      }
    }
    return { sourceId: capture.source.entryId, capturedJson: capture.rawJson, objectPaths, valuePaths, excludedPaths: [] };
  } catch { throw "UNRESOLVED_SOURCE"; }
}
