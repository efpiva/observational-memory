import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { JsonCode, JsonPath } from "@efpiva/observational-memory/source-json";
import { JSON_WIRE_BYTES } from "@efpiva/observational-memory/source-json";
import { decodeSourceEvent } from "./source-event.ts";
import type { SourceEventEnvelope } from "./source-event.ts";

type Block = Readonly<{ kind: "text"; text: string } | { kind: "thinking"; thinking: string; redacted?: boolean }
  | { kind: "tool_call"; id: string; name: string; argumentsJson: string }
  | { kind: "image"; data: string; mimeType: string; examination: "unexamined" }>;
type Timing = Readonly<{ kind: "unix_millis"; value: string } | { kind: "unknown"; reason: "absent" | "unsupported" }>;
export const ACCEPTED_MESSAGE_PROFILE = "openclaw-2026.11.5/accepted-message-v1";
export interface AcceptedMessageEnvelope {
  readonly category: "accepted_delivery"; readonly sourceId: string;
  readonly role: "user" | "assistant" | "toolResult";
}
type ContentEnvelope = SourceEventEnvelope | AcceptedMessageEnvelope;
export type SourceContentResult<E extends ContentEnvelope = SourceEventEnvelope> = Readonly<{
  status: "normalized_subset"; completeness: "unassessed"; envelope: Readonly<E>;
  protectedCapture: Readonly<{ capturedJson: string }>; bodyTimestamp: Timing;
  content: readonly Block[];
  toolResult?: Readonly<{ toolCallId: string; toolName: string; isError: boolean; details: Readonly<{ presence: "absent" } | { presence: "present"; rawJson: string }> }>;
  uninterpretedFields: Readonly<{ entry: readonly string[]; message: readonly string[]; blocks: readonly (readonly string[])[] }>;
  markerPresence: Readonly<{ userFields: readonly string[]; openclawMetadata: boolean }>;
  limitations: readonly ["opaque_metadata_unexamined", "images_unexamined", "source_completeness_unassessed"];
}> | Readonly<{ status: "refused"; code: JsonCode | "INVALID_CONTENT" | "UNSUPPORTED_CONTENT" | "NON_MESSAGE" | "EVENT_DECODE_REFUSED" }>;
const object = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const own = (o: object, key: string) => Object.hasOwn(o, key);
function refuse(code: Exclude<SourceContentResult, { status: "normalized_subset" }>["code"]): never { throw code; }
function string(v: unknown, limit = 2 * 1024 * 1024, nonblank = false): string {
  if (typeof v !== "string" || !v.isWellFormed()) refuse("INVALID_CONTENT");
  if (Buffer.byteLength(v) > limit) refuse("CANNOT_FIT");
  if (nonblank && v.trim().length === 0) refuse("INVALID_CONTENT");
  return v;
}
function identifier(v: unknown): string { return string(v, 1024, true); }
/** Protected subset only. No hooks, source authority, model rendering or I/O. */
export async function normalizeSourceContent(binding: Pick<NativeBinding, "inspectJson">, profile: string, capturedJson: string): Promise<SourceContentResult> {
  try {
    string(capturedJson);
    const decoded = decodeSourceEvent(profile, capturedJson);
    if (decoded.status !== "decoded") refuse("EVENT_DECODE_REFUSED");
    if (decoded.envelope.category !== "message") refuse("NON_MESSAGE");
    const entry = JSON.parse(capturedJson) as Record<string, unknown>;
    return await normalizeMessage(binding, capturedJson, decoded.envelope, decoded.envelope.role,
      entry.message as Record<string, unknown>, ["message"], entry);
  } catch (code) { return normalizationFailure(code); }
}
/** Caller-supplied plugin identity, not proof of acceptance or source authority.
 * Interpret the original message at the root. Never fabricate a session-v3 event. */
export async function normalizeAcceptedMessage(binding: Pick<NativeBinding, "inspectJson">, profile: string, sourceId: string, rawJson: string): Promise<SourceContentResult<AcceptedMessageEnvelope>> {
  try {
    if (profile !== ACCEPTED_MESSAGE_PROFILE || typeof sourceId !== "string" || sourceId.length !== 73 || !/^accepted:[a-f0-9]{64}$/.test(sourceId)) refuse("INVALID_REQUEST");
    string(rawJson);
    let message: unknown;
    try { message = JSON.parse(rawJson); } catch { refuse("INVALID_JSON"); }
    if (!object(message)) refuse("INVALID_CONTENT");
    const role = message.role;
    if (role !== "user" && role !== "assistant" && role !== "toolResult") refuse("UNSUPPORTED_CONTENT");
    return await normalizeMessage(binding, rawJson, { category: "accepted_delivery", sourceId, role }, role, message, []);
  } catch (code) { return normalizationFailure(code); }
}
async function normalizeMessage<E extends ContentEnvelope>(binding: Pick<NativeBinding, "inspectJson">, capturedJson: string, inputEnvelope: E,
  role: AcceptedMessageEnvelope["role"], message: Record<string, unknown>, base: JsonPath, entry?: Record<string, unknown>): Promise<SourceContentResult<E>> {
  try {
    const envelope = Object.freeze<E>({ ...inputEnvelope });
    for (const value of Object.values(envelope)) if (typeof value === "string") string(value);
    let inventoryCount = 0;
    function inventory(o: Record<string, unknown>, used: readonly string[]): readonly string[] {
      const names = Object.keys(o);
      if (names.length > 4096) refuse("CANNOT_FIT");
      const unused = names.filter(k => !used.includes(k));
      inventoryCount += unused.length;
      if (inventoryCount > 4096) refuse("CANNOT_FIT");
      return Object.freeze(unused.map(k => string(k, 1024)));
    }
    const objectPaths: JsonPath[] = entry ? [[], base] : [[]];
    const valuePaths: JsonPath[] = [];
    const blocks: Block[] = [];
    const blockFields: (readonly string[])[] = [];
    const rawAssignments: ((raw: string) => void)[] = [];
    const raw = (path: JsonPath, assign: (value: string) => void) => { valuePaths.push(path); rawAssignments.push(assign); };
    const content = message.content;
    if (typeof content === "string") {
      if (role !== "user") refuse("UNSUPPORTED_CONTENT");
      blocks.push({ kind: "text", text: string(content) });
    } else {
      if (!Array.isArray(content)) refuse("INVALID_CONTENT");
      if (content.length > 128) refuse("CANNOT_FIT");
      for (const [index, block] of content.entries()) {
        if (!object(block)) refuse("INVALID_CONTENT");
        const path = [...base, "content", index];
        objectPaths.push(path);
        switch (block.type) {
          case "text":
            blocks.push({ kind: "text", text: string(block.text) });
            blockFields.push(inventory(block, ["type", "text"]));
            break;
          case "image":
            if (role === "assistant") refuse("UNSUPPORTED_CONTENT");
            blocks.push({ kind: "image", data: string(block.data), mimeType: identifier(block.mimeType), examination: "unexamined" });
            blockFields.push(inventory(block, ["type", "data", "mimeType"]));
            break;
          case "thinking": {
            if (role !== "assistant") refuse("UNSUPPORTED_CONTENT");
            if (own(block, "redacted") && typeof block.redacted !== "boolean") refuse("INVALID_CONTENT");
            // Inspect original nested bytes so JSON.parse last-wins cannot
            // hide duplicate decoded replay keys from the pinned field selector.
            if (object(block.openclawReasoningReplay)) objectPaths.push([...path, "openclawReasoningReplay"]);
            blocks.push({ kind: "thinking", thinking: string(block.thinking), ...(own(block, "redacted") ? { redacted: block.redacted as boolean } : {}) });
            blockFields.push(inventory(block, ["type", "thinking", "redacted"]));
            break;
          }
          case "toolCall": {
            if (role !== "assistant") refuse("UNSUPPORTED_CONTENT");
            if (!object(block.arguments)) refuse("INVALID_CONTENT");
            const position = blocks.length;
            const id = identifier(block.id); const name = identifier(block.name);
            blocks.push({ kind: "tool_call", id, name, argumentsJson: "" });
            raw([...path, "arguments"], argumentsJson => { blocks[position] = { kind: "tool_call", id, name, argumentsJson }; });
            blockFields.push(inventory(block, ["type", "id", "name", "arguments"]));
            break;
          }
          default: refuse("UNSUPPORTED_CONTENT");
        }
      }
    }
    let toolResult: Extract<SourceContentResult, { status: "normalized_subset" }>["toolResult"];
    if (role === "toolResult") {
      const toolCallId = identifier(message.toolCallId); const toolName = identifier(message.toolName);
      if (typeof message.isError !== "boolean") refuse("INVALID_CONTENT");
      const isError = message.isError;
      toolResult = { toolCallId, toolName, isError, details: Object.freeze({ presence: "absent" }) };
      if (own(message, "details")) raw([...base, "details"], rawJson => { toolResult = { toolCallId, toolName, isError, details: Object.freeze({ presence: "present", rawJson }) }; });
    }
    const bodyTimestamp: Timing = !own(message, "timestamp") ? Object.freeze({ kind: "unknown", reason: "absent" })
      : typeof message.timestamp === "number" && Number.isSafeInteger(message.timestamp)
        ? Object.freeze({ kind: "unix_millis", value: String(message.timestamp) }) : Object.freeze({ kind: "unknown", reason: "unsupported" });
    const uninterpretedFields = Object.freeze({
      entry: entry ? inventory(entry, ["type", "id", "parentId", "timestamp", "appendMode", "supersedesEntryId", "message"]) : Object.freeze([]),
      message: inventory(message, ["role", "content", "timestamp", ...(role === "toolResult" ? ["toolCallId", "toolName", "isError", "details"] : [])]),
      blocks: Object.freeze(blockFields),
    });
    // Retain every user field's presence, including legacy/unknown marker names.
    // This avoids guessing which legacy flags confer meaning. None confer authority.
    const markerPresence = Object.freeze({ userFields: Object.freeze(role === "user"
      ? Object.keys(message).map(k => string(k, 1024)) : []),
      openclawMetadata: own(message, "__openclaw") });
    // These are now interpreted control envelopes in the pinned field selector.
    // Validate their immediate keys without decoding arbitrary metadata payloads.
    if (role === "user" && object(message.provenance)) objectPaths.push([...base, "provenance"]);
    if (object(message.__openclaw)) {
      objectPaths.push([...base, "__openclaw"]);
      if (object(message.__openclaw.modelPromptProjection)) objectPaths.push([...base, "__openclaw", "modelPromptProjection"]);
    }
    const checked = await binding.inspectJson({ capturedJson, objectPaths, valuePaths });
    if (checked.status !== "ok") refuse(checked.code);
    checked.values.forEach((value, i) => rawAssignments[i](value));
    const result = Object.freeze({ status: "normalized_subset" as const, completeness: "unassessed" as const,
      envelope, protectedCapture: Object.freeze({ capturedJson }), bodyTimestamp,
      content: Object.freeze(blocks.map(b => Object.freeze(b))), ...(toolResult ? { toolResult: Object.freeze(toolResult) } : {}),
      uninterpretedFields, markerPresence,
      limitations: Object.freeze(["opaque_metadata_unexamined", "images_unexamined", "source_completeness_unassessed"] as const),
    });
    if (Buffer.byteLength(JSON.stringify(result)) > JSON_WIRE_BYTES) refuse("CANNOT_FIT");
    return result;
  } catch (code) { return normalizationFailure(code); }
}
function normalizationFailure(code: unknown): Extract<SourceContentResult, { status: "refused" }> {
  const codes = ["INVALID_REQUEST", "INVALID_JSON", "AMBIGUOUS_OBJECT", "INVALID_PATH", "CANNOT_FIT", "INCOMPATIBLE_WIRE", "CAPACITY", "NATIVE_FAILURE", "INVALID_REPLY", "INVALID_CONTENT", "UNSUPPORTED_CONTENT", "NON_MESSAGE", "EVENT_DECODE_REFUSED"];
  return Object.freeze({ status: "refused", code: typeof code === "string" && codes.includes(code) ? code as Exclude<SourceContentResult, { status: "normalized_subset" }>["code"] : "NATIVE_FAILURE" });
}
