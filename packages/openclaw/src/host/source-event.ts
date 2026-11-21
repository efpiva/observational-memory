import { Buffer } from "node:buffer";

/** Development ceilings for one captured event, not a native snapshot budget. */
export const MAX_CAPTURED_EVENT_BYTES = 2 * 1024 * 1024;
export const MAX_CONTROL_IDENTIFIER_BYTES = 1024;
export const SOURCE_EVENT_PROFILE = "openclaw-2026.11.5/session-v3";

type RawTimestamp = string | number | undefined;
type TreeEnvelope = {
  id: string;
  parentId: string | null;
  timestamp: RawTimestamp;
  appendMode?: "side";
};
type ResetReason = "new" | "reset" | "idle" | "daily" | "cron-stale";

/** Envelope interpretation only. Bodies and unknown metadata remain opaque. */
export type SourceEventEnvelope =
  | { category: "header"; type: "session"; version: 3; id: string; timestamp: RawTimestamp }
  | (TreeEnvelope & (
    | { category: "message"; type: "message"; role: "user" | "assistant" | "toolResult"; supersedesEntryId?: string }
    | { category: "generated_summary"; type: "compaction"; firstKeptEntryId: string }
    | { category: "generated_summary"; type: "branch_summary"; fromId: string }
    | { category: "navigation"; type: "reset"; reason: ResetReason; firstKeptEntryId?: string }
    | { category: "navigation"; type: "leaf"; targetId: string | null; appendParentId?: string | null }
    | { category: "custom"; type: "custom" | "custom_message"; customType: string }
    | { category: "metadata"; type: "thinking_level_change"; thinkingLevel: string }
    | { category: "metadata"; type: "model_change"; provider: string; modelId: string }
    | { category: "metadata"; type: "label"; targetId: string }
    | { category: "metadata"; type: "session_info" }
  ));

export type SourceEventDecodeResult =
  | {
    status: "decoded";
    envelope: SourceEventEnvelope;
    /** Sensitive capture, not model input or policy-approved data. Never log it. */
    protectedCapture: { capturedJson: string };
  }
  | { status: "malformed"; code: "invalid_byte_limit" | "invalid_input" | "invalid_json" | "invalid_envelope" }
  | { status: "unsupported"; code: "profile" | "header_version" | "kind" | "shape" | "role" | "append_mode" }
  | { status: "cannot_fit"; code: "event_bytes" | "identifier_bytes" };

function object(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function identifier(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function nullableIdentifier(value: unknown): value is string | null {
  return value === null || identifier(value);
}

function content(value: unknown): boolean {
  return typeof value === "string" || Array.isArray(value);
}

/**
 * Decode exactly one explicitly pinned capture representation, not database bytes.
 * This does not read, admit, normalize, order or establish coverage of sources.
 * The byte check precedes parsing; callers may lower but never raise its ceiling.
 */
export function decodeSourceEvent(
  profile: string,
  capturedJson: string,
  maxBytes: number = MAX_CAPTURED_EVENT_BYTES,
): SourceEventDecodeResult {
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1 || maxBytes > MAX_CAPTURED_EVENT_BYTES) {
    return { status: "malformed", code: "invalid_byte_limit" };
  }
  if (typeof capturedJson !== "string") {
    return { status: "malformed", code: "invalid_input" };
  }
  if (Buffer.byteLength(capturedJson, "utf8") > maxBytes) {
    return { status: "cannot_fit", code: "event_bytes" };
  }
  if (profile !== SOURCE_EVENT_PROFILE) {
    return { status: "unsupported", code: "profile" };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(capturedJson);
  } catch {
    return { status: "malformed", code: "invalid_json" };
  }
  if (!object(parsed)) {
    return { status: "unsupported", code: "shape" };
  }
  const event = parsed;
  const invalid = { status: "malformed", code: "invalid_envelope" } as const;
  if (typeof event.type !== "string") return invalid;
  // Unknown kinds refuse without trying to reinterpret their envelope.
  switch (event.type) {
    case "session": case "message": case "compaction": case "branch_summary":
    case "reset": case "leaf": case "custom": case "custom_message":
    case "thinking_level_change": case "model_change": case "label": case "session_info":
      break;
    default:
      return { status: "unsupported", code: "kind" };
  }
  if (event.type === "session" && event.version !== 3) {
    return { status: "unsupported", code: "header_version" };
  }
  if (!identifier(event.id)) return invalid;
  if (event.timestamp !== undefined && typeof event.timestamp !== "string" &&
      !(typeof event.timestamp === "number" && Number.isSafeInteger(event.timestamp))) {
    return invalid;
  }
  const timestamp = event.timestamp as RawTimestamp;
  const identifiers = [event.id];
  const finish = (envelope: SourceEventEnvelope): SourceEventDecodeResult => {
    if (identifiers.some((value) => Buffer.byteLength(value, "utf8") > MAX_CONTROL_IDENTIFIER_BYTES)) {
      return { status: "cannot_fit", code: "identifier_bytes" };
    }
    return { status: "decoded", envelope, protectedCapture: { capturedJson } };
  };
  if (event.type === "session") {
    return finish({ category: "header", type: "session", version: 3, id: event.id, timestamp });
  }
  if (!nullableIdentifier(event.parentId)) return invalid;
  if (event.appendMode !== undefined && event.appendMode !== "side") {
    return { status: "unsupported", code: "append_mode" };
  }
  if (event.parentId !== null) identifiers.push(event.parentId);
  const base: TreeEnvelope = {
    id: event.id,
    parentId: event.parentId,
    timestamp,
    ...(event.appendMode === "side" ? { appendMode: "side" } : {}),
  };
  switch (event.type) {
    case "message": {
      if (!object(event.message) || typeof event.message.role !== "string" || !content(event.message.content)) {
        return invalid;
      }
      const role = event.message.role;
      if (role !== "user" && role !== "assistant" && role !== "toolResult") {
        return { status: "unsupported", code: "role" };
      }
      if (event.supersedesEntryId !== undefined && !identifier(event.supersedesEntryId)) return invalid;
      if (event.supersedesEntryId !== undefined) identifiers.push(event.supersedesEntryId);
      return finish({ ...base, category: "message", type: "message", role,
        ...(event.supersedesEntryId !== undefined ? { supersedesEntryId: event.supersedesEntryId } : {}) });
    }
    case "compaction":
      if (!identifier(event.firstKeptEntryId) || typeof event.summary !== "string" ||
          typeof event.tokensBefore !== "number" || !Number.isFinite(event.tokensBefore)) return invalid;
      identifiers.push(event.firstKeptEntryId);
      return finish({ ...base, category: "generated_summary", type: "compaction", firstKeptEntryId: event.firstKeptEntryId });
    case "branch_summary":
      if (!identifier(event.fromId) || typeof event.summary !== "string") return invalid;
      identifiers.push(event.fromId);
      return finish({ ...base, category: "generated_summary", type: "branch_summary", fromId: event.fromId });
    case "reset": {
      const reason = event.reason;
      if (typeof reason !== "string") return invalid;
      if (reason !== "new" && reason !== "reset" && reason !== "idle" && reason !== "daily" && reason !== "cron-stale") {
        return { status: "unsupported", code: "shape" };
      }
      if (event.firstKeptEntryId !== undefined && !identifier(event.firstKeptEntryId)) return invalid;
      if (event.firstKeptEntryId !== undefined) identifiers.push(event.firstKeptEntryId);
      return finish({ ...base, category: "navigation", type: "reset", reason,
        ...(event.firstKeptEntryId !== undefined ? { firstKeptEntryId: event.firstKeptEntryId } : {}) });
    }
    case "leaf":
      if (!nullableIdentifier(event.targetId) ||
          (event.appendParentId !== undefined && !nullableIdentifier(event.appendParentId))) return invalid;
      if (event.targetId !== null) identifiers.push(event.targetId);
      if (typeof event.appendParentId === "string") identifiers.push(event.appendParentId);
      return finish({ ...base, category: "navigation", type: "leaf", targetId: event.targetId,
        ...(event.appendParentId !== undefined ? { appendParentId: event.appendParentId } : {}) });
    case "custom": case "custom_message":
      if (!identifier(event.customType)) return invalid;
      if (event.type === "custom_message" && (!content(event.content) || typeof event.display !== "boolean" ||
          (event.excludeFromContext !== undefined && typeof event.excludeFromContext !== "boolean"))) return invalid;
      identifiers.push(event.customType);
      return finish({ ...base, category: "custom", type: event.type, customType: event.customType });
    case "thinking_level_change":
      if (!identifier(event.thinkingLevel)) return invalid;
      identifiers.push(event.thinkingLevel);
      return finish({ ...base, category: "metadata", type: "thinking_level_change", thinkingLevel: event.thinkingLevel });
    case "model_change":
      if (!identifier(event.provider) || !identifier(event.modelId)) return invalid;
      identifiers.push(event.provider, event.modelId);
      return finish({ ...base, category: "metadata", type: "model_change", provider: event.provider, modelId: event.modelId });
    case "label":
      if (!identifier(event.targetId) || (event.label !== undefined && typeof event.label !== "string")) return invalid;
      identifiers.push(event.targetId);
      return finish({ ...base, category: "metadata", type: "label", targetId: event.targetId });
    case "session_info":
      if (event.name !== undefined && typeof event.name !== "string") return invalid;
      return finish({ ...base, category: "metadata", type: "session_info" });
  }
}
