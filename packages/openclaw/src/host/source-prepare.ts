import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array, timestamp } from "@efpiva/observational-memory/recording-wire";
import type { RecorderSource } from "@efpiva/observational-memory/recording-wire";
import type { JsonCode, JsonPath } from "@efpiva/observational-memory/source-json";
import type { ExcludedPaths, SourceFields } from "@efpiva/observational-memory/source-prepare";
import { ACCEPTED_MESSAGE_PROFILE, normalizeAcceptedMessage, normalizeSourceContent } from "./source-content.ts";
import type { AcceptedMessageEnvelope, SourceContentResult } from "./source-content.ts";
import { decodeSourceEvent, SOURCE_EVENT_PROFILE } from "./source-event.ts";
import { historicalSourceTimestamp } from "./historical-timestamp.ts";
import { historicalMetadata } from "./historical-metadata.ts";
import { historicalAuxiliary } from "./historical-auxiliary.ts";
import { historicalBookkeeping } from "./historical-bookkeeping.ts";
import { HISTORICAL_ASSISTANT_CONTAINERS, historicalOuterMetadata } from "./historical-delivery.ts";
import { HISTORICAL_RETAINED_SOURCE_FORMAT, supportedHistoricalSourceFormat } from "./historical-source-profile.ts";
export { HISTORICAL_RETAINED_SOURCE_FORMAT } from "./historical-source-profile.ts";
import { historicalDescriptor, historicalEntry, historicalObserverInput } from "@efpiva/observational-memory/historical-source-input";
import type { HistoricalDescriptor, HistoricalEntry, HistoricalObserverInput } from "@efpiva/observational-memory/historical-source-input";
import { scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
export const SOURCE_SELECTION_PROFILE = "openclaw-2026.11.5/source-fields-v5";
export const ACCEPTED_SELECTION_PROFILE = "openclaw-2026.11.5/accepted-fields-v5";
export const HISTORICAL_SELECTION_PROFILE = "openclaw-2026.11.5/historical-event-v1";
type SelectionProfile = typeof SOURCE_SELECTION_PROFILE | typeof ACCEPTED_SELECTION_PROFILE | typeof HISTORICAL_SELECTION_PROFILE;
type PreparationBinding = Pick<NativeBinding, "inspectJson" | "prepareSourceFields">;
type NormalizationCode = Extract<SourceContentResult, { status: "refused" }>["code"];
export type SourceBatchResult = Readonly<{
  status: "prepared_candidate"; completeness: "unassessed"; selectionProfile: SelectionProfile;
  body: string; bodyBytes: number; excluded: readonly ExcludedPaths[];
}> | Readonly<{ status: "refused"; code: NormalizationCode | JsonCode | "UNRESOLVED_SOURCE" }>;
const ENTRY = ["type", "id", "parentId", "timestamp", "appendMode", "supersedesEntryId"] as const;
const COMMON = ["role", "timestamp"] as const;
const USER = ["synthetic", "runtimeContext", "runtimeContextCarrier", "runtimeContextCarrierRetained", "operatorMessage", "idempotencyKey", "display"] as const;
const ASSISTANT = ["stopReason", "endTurn", "turnId", "errorMessage", "errorCode", "errorType", "errorBody", "retryAfterMs", "diagnostics", "idempotencyKey"] as const;
const TOOL = ["toolCallId", "toolName", "isError", "details", "idempotencyKey"] as const;
const TRANSPORT = ["api", "provider", "model", "responseModel", "responseAccessProgram", "responseId", "providerReplay", "usage"] as const;
const TEXT = ["type", "text"] as const;
const THINKING = ["type", "thinking", "redacted"] as const;
const CALL = ["type", "id", "name", "arguments", "async", "executionMode"] as const;
const MAX_BYTES = 2 * 1024 * 1024;
type Refusal = Extract<SourceBatchResult, { status: "refused" }>;
export type SourceSelectionResult = Readonly<{ status: "selected_fields"; selectionProfile: SelectionProfile; sources: readonly SourceFields[] }> | Refusal;
export interface AcceptedMessageCapture { readonly sourceId: string; readonly rawJson: string }
const refuse = (code: Refusal["code"]): Refusal => Object.freeze({ status: "refused", code });
function selectionFailure(code: unknown): Refusal { return refuse(code === "UNRESOLVED_SOURCE" ? code : "NATIVE_FAILURE"); }
function selected(selectionProfile: SelectionProfile, sources: SourceFields[]): SourceSelectionResult {
  const freezePaths = (paths: readonly JsonPath[]) => Object.freeze(paths.map(p => Object.freeze([...p])));
  return Object.freeze({ status: "selected_fields", selectionProfile, sources: Object.freeze(sources.map(s => Object.freeze({ ...s,
    objectPaths: freezePaths(s.objectPaths), valuePaths: freezePaths(s.valuePaths), excludedPaths: freezePaths(s.excludedPaths) }))) });
}
/** Both representations share the same pinned field accounting, but different
 * root paths and identities. Original captured bytes remain untouched. */
function messageFields(sourceId: string, capturedJson: string, role: AcceptedMessageEnvelope["role"],
  message: Record<string, unknown>, base: JsonPath, entry?: Record<string, unknown>, historical = false): SourceFields {
  const objectPaths: JsonPath[] = entry ? [[], base] : [[]];
  const valuePaths: JsonPath[] = []; const excludedPaths: JsonPath[] = [];
  function select(o: Record<string, unknown>, path: JsonPath, keep: readonly string[], exclude: readonly string[], containers: readonly string[] = []) {
    if (Object.keys(o).some(k => !keep.includes(k) && !exclude.includes(k) && !containers.includes(k))) throw "UNRESOLVED_SOURCE";
    for (const key of keep) if (Object.hasOwn(o, key)) valuePaths.push([...path, key]);
    for (const key of exclude) if (Object.hasOwn(o, key)) excludedPaths.push([...path, key]);
  }
  if (entry) select(entry, [], ENTRY, [], ["message"]);
  select(message, base, [...COMMON, ...(role === "user" ? USER : role === "assistant" ? ASSISTANT : TOOL)], role === "assistant" ? TRANSPORT : [], ["content", "__openclaw", ...(role === "user" ? ["provenance"] : []), ...(historical && role === "assistant" ? HISTORICAL_ASSISTANT_CONTAINERS : [])]);
  // Pinned producer: user-turn-transcript.{types,message,metadata}.ts and
  // transcript-events.ts. These fields are evidence, never authority grants.
  const object = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v);
  const identifier = (v: unknown, maxBytes = 1024) => { try { return text(v, maxBytes); } catch { throw "UNRESOLVED_SOURCE"; } };
  // session-tool-result-guard.ts tags runtime continuations on user messages.
  // Preserve these tags as source evidence, not trust or human-authorship proof.
  if (Object.hasOwn(message, "display") && typeof message.display !== "boolean") throw "UNRESOLVED_SOURCE";
  if (historical) historicalOuterMetadata(message, role, base, objectPaths, valuePaths);
  else if (Object.hasOwn(message, "provenance")) {
    const provenance = message.provenance, path = [...base, "provenance"];
    if (!object(provenance) || provenance.kind !== "internal_system") throw "UNRESOLVED_SOURCE";
    objectPaths.push(path);
    select(provenance, path, ["kind"], []);
  }
  if (Object.hasOwn(message, "idempotencyKey")) identifier(message.idempotencyKey);
  if (historical && Object.hasOwn(message, "__openclaw")) {
    historicalMetadata(message.__openclaw, role, [...base, "__openclaw"], objectPaths, valuePaths);
  } else if (Object.hasOwn(message, "__openclaw")) {
    const metadata = message.__openclaw, path = [...base, "__openclaw"];
    if (!object(metadata)) throw "UNRESOLVED_SOURCE";
    objectPaths.push(path);
    select(metadata, path, role === "user" ? ["senderIsOwner", "senderId", "senderName"] : ["runId"], [],
      role === "user" ? ["senderIdentity", "requesterOrigin", "modelPromptProjection"] : []);
    if (Object.hasOwn(metadata, "senderIsOwner") && typeof metadata.senderIsOwner !== "boolean") throw "UNRESOLVED_SOURCE";
    if (Object.hasOwn(metadata, "runId")) identifier(metadata.runId);
    for (const key of ["senderId", "senderName"]) if (Object.hasOwn(metadata, key)) identifier(metadata[key]);
    if (Object.hasOwn(metadata, "senderIdentity")) {
      const identity = metadata.senderIdentity, identityPath = [...path, "senderIdentity"];
      if (!object(identity) || identity.type !== "profile") throw "UNRESOLVED_SOURCE";
      // Match the pinned transcript reader's UTF-16 bound as well as our byte bound.
      if (identifier(identity.id, 2048).length > 512) throw "UNRESOLVED_SOURCE";
      objectPaths.push(identityPath);
      select(identity, identityPath, ["type", "id"], []);
    }
    if (Object.hasOwn(metadata, "requesterOrigin")) {
      const origin = metadata.requesterOrigin, originPath = [...path, "requesterOrigin"];
      if (!object(origin)) throw "UNRESOLVED_SOURCE";
      identifier(origin.sessionKey);
      if (Object.hasOwn(origin, "operatorProfileId")) identifier(origin.operatorProfileId);
      objectPaths.push(originPath);
      select(origin, originPath, ["sessionKey", "operatorProfileId"], []);
    }
    if (Object.hasOwn(metadata, "modelPromptProjection")) {
      const projection = metadata.modelPromptProjection, projectionPath = [...path, "modelPromptProjection"];
      if (!object(projection) || projection.version !== 1) throw "UNRESOLVED_SOURCE";
      try { text(projection.text, MAX_BYTES, false); } catch { throw "UNRESOLVED_SOURCE"; }
      objectPaths.push(projectionPath);
      select(projection, projectionPath, ["version", "text"], []);
    }
    if (!Object.keys(metadata).length) valuePaths.push(path);
  }
  const content = message.content;
  if (typeof content === "string" || (Array.isArray(content) && content.length === 0)) valuePaths.push([...base, "content"]);
  else if (Array.isArray(content)) {
    for (const [i, value] of content.entries()) {
      const block = value as Record<string, unknown>; const path = [...base, "content", i];
      objectPaths.push(path);
      switch (block.type) {
        case "text": select(block, path, TEXT, ["textSignature"]); break;
        case "thinking":
          if (block.redacted === true) throw "UNRESOLVED_SOURCE";
          if (Object.hasOwn(block, "openclawReasoningReplay")) {
            // Pinned openai-responses-contracts.ts: opaque encrypted-reasoning
            // replay context is transport metadata, never evidence or authority.
            const replay = block.openclawReasoningReplay;
            const hashes = ["baseUrlHash", "sessionHash", "authProfileHash"];
            if (!object(replay) || replay.v !== 1 || replay.source !== "openai-responses"
              || Object.keys(replay).some(k => !["v", "source", "provider", "api", "model", ...hashes].includes(k))) throw "UNRESOLVED_SOURCE";
            for (const key of ["provider", "api", "model"]) identifier(replay[key]);
            for (const key of hashes) if (Object.hasOwn(replay, key)) {
              try { text(replay[key], 1024, false); } catch { throw "UNRESOLVED_SOURCE"; }
            }
            objectPaths.push([...path, "openclawReasoningReplay"]);
          }
          select(block, path, THINKING, ["thinkingSignature", "openclawReasoningReplay"]); break;
        case "toolCall": select(block, path, CALL, ["thoughtSignature"]); break;
        default: throw "UNRESOLVED_SOURCE";
      }
    }
  } else throw "UNRESOLVED_SOURCE"; // Normalization has already validated content.
  return { sourceId, capturedJson, objectPaths, valuePaths, excludedPaths };
}
/** Pinned selection only. No acquisition, admission, model exposure or examination. */
export async function selectSourceBatchFields(binding: PreparationBinding, profile: string, capturedJsons: readonly string[]): Promise<SourceSelectionResult> {
  let captures: string[];
  try {
    if (profile !== SOURCE_EVENT_PROFILE) return refuse("INVALID_REQUEST");
    let total = 0;
    captures = array(capturedJsons, 16).map(value => {
      const capture = text(value, MAX_BYTES, false);
      total += Buffer.byteLength(capture); if (total > MAX_BYTES) throw new Error();
      return capture;
    });
    if (captures.length === 0) return refuse("INVALID_REQUEST");
  } catch { return refuse("INVALID_REQUEST"); }
  try {
    const sources: SourceFields[] = [];
    for (const capturedJson of captures) {
      const normalized = await normalizeSourceContent(binding, profile, capturedJson);
      if (normalized.status !== "normalized_subset") return normalized;
      if (normalized.envelope.category !== "message") return refuse("NON_MESSAGE");
      const entry = JSON.parse(capturedJson) as Record<string, unknown>;
      sources.push(messageFields(normalized.envelope.id, capturedJson, normalized.envelope.role,
        entry.message as Record<string, unknown>, ["message"], entry));
    }
    return selected(SOURCE_SELECTION_PROFILE, sources);
  } catch (code) { return selectionFailure(code); }
}
/** Descriptor-bound historical field selection only. No source read, acceptance,
 * completeness, disposition or model authority is established by validation. */
export async function selectHistoricalBatchFields(binding: PreparationBinding, request: {
  readonly profile: string; readonly scope: RuntimeScope; readonly input: HistoricalObserverInput;
}): Promise<SourceSelectionResult> {
  let input: HistoricalObserverInput;
  try {
    const r = plainData(request, ["profile", "scope", "input"]);
    if (r.profile !== HISTORICAL_SELECTION_PROFILE) return refuse("INVALID_REQUEST");
    input = historicalObserverInput(r.input, runtimeScope(r.scope));
    if (!supportedHistoricalSourceFormat(input.descriptor.sourceFormat)) return refuse("INVALID_REQUEST");
  } catch { return refuse("INVALID_REQUEST"); }
  return selectHistoricalEntries(binding, input.descriptor, input.entries);
}
/** Progress-independent single-entry selection uses the same descriptor and entry codecs. */
export async function selectHistoricalEntryFields(binding: PreparationBinding, request: {
  readonly scope: RuntimeScope; readonly descriptor: HistoricalDescriptor; readonly entry: HistoricalEntry;
}): Promise<SourceSelectionResult> {
  try {
    const r = plainData(request, ["scope", "descriptor", "entry"]), scope = runtimeScope(r.scope);
    const descriptor = historicalDescriptor(r.descriptor, scope);
    if (!supportedHistoricalSourceFormat(descriptor.sourceFormat)) return refuse("INVALID_REQUEST");
    return await selectHistoricalEntries(binding, descriptor, [historicalEntry(r.entry, descriptor)]);
  } catch { return refuse("INVALID_REQUEST"); }
}
/** Proposed source-bound omission only. Not a stored disposition, examination,
 * checkpoint, selector authority or model grant. Contains no captured body. */
export type InstalledHistoricalSelectionResult = SourceSelectionResult | Readonly<{
  status: "proposed_exclusion"; ordinal: string; source: RecorderSource;
  reason: "generated_summary" | "runtime_bookkeeping" | "before_lookback";
}>;
/** Installed retained-events profile only. The caller supplies one already-authorized
 * entry and an explicit frozen absolute cutoff (signed i64 decimal milliseconds),
 * or null for no lookback. No clock/config reads or processing/persistence effects. */
export async function selectInstalledHistoricalEntryFields(binding: PreparationBinding, request: {
  readonly scope: RuntimeScope; readonly descriptor: HistoricalDescriptor; readonly entry: HistoricalEntry;
  readonly cutoffUnixMillis: string | null;
}): Promise<InstalledHistoricalSelectionResult> {
  let scope: RuntimeScope, descriptor: HistoricalDescriptor, capture: HistoricalEntry, cutoff: string | null;
  try {
    const r = plainData(request, ["scope", "descriptor", "entry", "cutoffUnixMillis"]);
    scope = runtimeScope(r.scope);
    descriptor = historicalDescriptor(r.descriptor, scope);
    if (descriptor.sourceFormat !== HISTORICAL_RETAINED_SOURCE_FORMAT) return refuse("INVALID_REQUEST");
    capture = historicalEntry(r.entry, descriptor);
    const parsedCutoff = r.cutoffUnixMillis === null ? null : timestamp({ kind: "unix_millis", value: r.cutoffUnixMillis });
    if (parsedCutoff !== null && parsedCutoff.kind !== "unix_millis") return refuse("INVALID_REQUEST");
    cutoff = parsedCutoff === null ? null : parsedCutoff.value;
  } catch { return refuse("INVALID_REQUEST"); }
  try {
    // Inspect original root bytes before interpreting markers or native/time assertions.
    const checked = await binding.inspectJson({ capturedJson: capture.rawJson, objectPaths: [[]], valuePaths: [] });
    if (checked.status !== "ok") return refuse(checked.code);
    const raw = JSON.parse(capture.rawJson) as Record<string, unknown>;
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return refuse("UNRESOLVED_SOURCE");
    const outerTime = historicalSourceTimestamp(raw.timestamp);
    if (raw.id !== capture.native.entryId
      || (raw.type === "session" ? capture.native.parentEntryId !== null || raw.id !== scope.sessionId : raw.parentId !== capture.native.parentEntryId)
      || JSON.stringify(outerTime) !== JSON.stringify(capture.native.timestamp)) return refuse("UNRESOLVED_SOURCE");
    const excluded = (reason: "generated_summary" | "runtime_bookkeeping" | "before_lookback"): InstalledHistoricalSelectionResult =>
      Object.freeze({ status: "proposed_exclusion", ordinal: capture.ordinal, source: capture.source, reason });
    const bookkeeping = historicalBookkeeping(raw, capture.rawJson, scope.sessionId);
    if (bookkeeping) {
      const checked = await binding.inspectJson({ capturedJson: capture.rawJson, objectPaths: bookkeeping, valuePaths: [] });
      if (checked.status !== "ok") return refuse(checked.code);
      return excluded("runtime_bookkeeping");
    }
    if (raw.type === "compaction" || raw.type === "branch_summary") {
      // Do not infer this from prose, a category assertion, or a displayed notice.
      // The pinned decoder plus closed envelope rejects navigation/side appends.
      const decoded = decodeSourceEvent(SOURCE_EVENT_PROFILE, capture.rawJson);
      if (decoded.status !== "decoded" || decoded.envelope.category !== "generated_summary") return refuse("UNRESOLVED_SOURCE");
      const fields = raw.type === "compaction" ? ["firstKeptEntryId", "tokensBefore"] : ["fromId"];
      try {
        plainData(raw, ["type", "id", "parentId", "timestamp", "summary", "details", "fromHook", ...fields], ["timestamp", "details", "fromHook"]);
        for (const key of ["id", ...(raw.parentId === null ? [] : ["parentId"]), raw.type === "compaction" ? "firstKeptEntryId" : "fromId"]) text(raw[key], 1024);
        text(raw.summary, MAX_BYTES, false);
      } catch { return refuse("UNRESOLVED_SOURCE"); }
      if (Object.hasOwn(raw, "fromHook") && typeof raw.fromHook !== "boolean") return refuse("UNRESOLVED_SOURCE");
      return excluded("generated_summary");
    }
    // Unsupported content/metadata/navigation must refuse even when apparently old.
    // Reuse the exact existing field accounting, including nested duplicate checks.
    const selection = await selectHistoricalEntries(binding, descriptor, [capture]);
    if (selection.status !== "selected_fields") return selection;
    return cutoff !== null && outerTime.kind === "unix_millis" && BigInt(outerTime.value) < BigInt(cutoff)
      ? excluded("before_lookback") : selection;
  } catch (code) { return selectionFailure(code); }
}
async function selectHistoricalEntries(binding: PreparationBinding, descriptor: HistoricalDescriptor, entries: readonly HistoricalEntry[]): Promise<SourceSelectionResult> {
  try {
    const sources: SourceFields[] = [];
    for (const capture of entries) {
      let source = historicalAuxiliary(capture, descriptor.sourceFormat);
      if (!source) {
        const normalized = await normalizeSourceContent(binding, SOURCE_EVENT_PROFILE, capture.rawJson);
        if (normalized.status !== "normalized_subset") return normalized;
        const envelope = normalized.envelope;
        if (envelope.category !== "message") return refuse("NON_MESSAGE");
        if (envelope.id !== capture.native.entryId || envelope.parentId !== capture.native.parentEntryId
          || envelope.appendMode !== undefined || envelope.supersedesEntryId !== undefined) return refuse("UNRESOLVED_SOURCE");
        const entry = JSON.parse(capture.rawJson) as Record<string, unknown>;
        // Refuse explicit undefined-like/unknown navigation fields as well; only
        // absence qualifies this initial historical profile.
        if (Object.hasOwn(entry, "appendMode") || Object.hasOwn(entry, "supersedesEntryId")) return refuse("UNRESOLVED_SOURCE");
        source = messageFields(capture.source.entryId, capture.rawJson, envelope.role,
          entry.message as Record<string, unknown>, ["message"], entry, true);
      }
      // Inspect every selected container in the original bytes before returning
      // paths. JSON.parse must not erase duplicate decoded metadata keys.
      const checked = await binding.inspectJson({ capturedJson: capture.rawJson, objectPaths: source.objectPaths, valuePaths: [] });
      if (checked.status !== "ok") return refuse(checked.code);
      sources.push(source);
    }
    return selected(HISTORICAL_SELECTION_PROFILE, sources);
  } catch (code) { return selectionFailure(code); }
}
/** Whole supplied accepted-message batch, with plugin IDs kept separate from
 * native transcript identity. A store manifest and current policy are required
 * upstream; naming a capture accepted does not establish either here. */
export async function selectAcceptedBatchFields(binding: PreparationBinding, profile: string, input: readonly AcceptedMessageCapture[]): Promise<SourceSelectionResult> {
  let captures: AcceptedMessageCapture[];
  try {
    if (profile !== ACCEPTED_MESSAGE_PROFILE) return refuse("INVALID_REQUEST");
    let total = 0; const ids = new Set<string>();
    captures = array(input, 16).map(value => {
      const v = plainData(value, ["sourceId", "rawJson"]);
      const sourceId = text(v.sourceId, 73); const rawJson = text(v.rawJson, MAX_BYTES, false);
      if (!/^accepted:[a-f0-9]{64}$/.test(sourceId) || sourceId.length !== 73 || ids.has(sourceId)) throw new Error();
      ids.add(sourceId); total += Buffer.byteLength(rawJson); if (total > MAX_BYTES) throw new Error();
      return { sourceId, rawJson };
    });
    if (!captures.length) return refuse("INVALID_REQUEST");
  } catch { return refuse("INVALID_REQUEST"); }
  try {
    const sources: SourceFields[] = [];
    for (const capture of captures) {
      const normalized = await normalizeAcceptedMessage(binding, profile, capture.sourceId, capture.rawJson);
      if (normalized.status !== "normalized_subset") return normalized;
      sources.push(messageFields(capture.sourceId, capture.rawJson, normalized.envelope.role, JSON.parse(capture.rawJson), []));
    }
    return selected(ACCEPTED_SELECTION_PROFILE, sources);
  } catch (code) { return selectionFailure(code); }
}
function validLimit(value: number): boolean { return Number.isInteger(value) && value >= 1 && value <= MAX_BYTES; }
async function prepareSelected(binding: PreparationBinding, selection: SourceSelectionResult, maxOutputBytes: number): Promise<SourceBatchResult> {
  if (selection.status !== "selected_fields") return selection;
  try {
    const prepared = await binding.prepareSourceFields({ sources: selection.sources, maxOutputBytes });
    if (prepared.status !== "ok") return refuse(prepared.code);
    return Object.freeze({ status: "prepared_candidate", completeness: "unassessed", selectionProfile: selection.selectionProfile,
      body: prepared.body, bodyBytes: prepared.bodyBytes, excluded: prepared.excluded });
  } catch { return refuse("NATIVE_FAILURE"); }
}
/** Existing candidate behavior, using the same pinned selection. */
export async function prepareSourceBatch(binding: PreparationBinding, profile: string, capturedJsons: readonly string[], maxOutputBytes: number): Promise<SourceBatchResult> {
  if (!validLimit(maxOutputBytes)) return refuse("INVALID_REQUEST");
  return prepareSelected(binding, await selectSourceBatchFields(binding, profile, capturedJsons), maxOutputBytes);
}
export async function prepareAcceptedBatch(binding: PreparationBinding, profile: string, captures: readonly AcceptedMessageCapture[], maxOutputBytes: number): Promise<SourceBatchResult> {
  if (!validLimit(maxOutputBytes)) return refuse("INVALID_REQUEST");
  return prepareSelected(binding, await selectAcceptedBatchFields(binding, profile, captures), maxOutputBytes);
}
