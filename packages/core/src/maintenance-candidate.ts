import { createHash } from "node:crypto";
import { types } from "node:util";
import { plainData, text } from "./admission-wire.ts";
import { array, invalid, policyScope, scope as recorderScope } from "./recording-wire.ts";
import { captureMaintenanceRecorder } from "./maintenance-recording-wire.ts";
import type { MaintenanceRecorderRequest, MaintenanceRecorderStage } from "./maintenance-recording-wire.ts";
import { captureMemoryInput, comparePresentation, expectedOrientation, expectedRenderingBytes, fit, limit } from "./memory-view.ts";
import type { CapturedMemoryInput } from "./memory-view.ts";
import { coreJson, snapshotDigest } from "./membership-store-wire.ts";
import type { PositionedRecord } from "./membership-store-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { revision } from "./stage-store-wire.ts";
import { STAGE_CODES } from "./stage-candidate.ts";
import type { StageCode, StageTool } from "./stage-candidate.ts";
import type { Classification, PolicyScope } from "./policy/types.ts";

export interface MaintenanceCandidateRequest extends CapturedMemoryInput {
  readonly recordKind: "observation" | "reflection";
  readonly classificationMode: "not_configured" | "required";
  readonly pressureTokens: string; readonly targetTokens: string;
  readonly maxCandidates: number; readonly maxCandidateTextBytes: number;
  readonly maxOrientationRecords: number; readonly maxOrientationTextBytes: number;
  readonly maxOutputBytes: number;
}
export interface MaintenanceCandidateInventory {
  readonly role: "observation" | "reflection" | "orientation"; readonly id: string;
  readonly scope: PolicyScope; readonly contentDigest: string; readonly classification: Classification;
}
export type MaintenanceCandidateResult = Readonly<{ wireVersion: 1; status: "error"; code: StageCode }> | Readonly<{
  wireVersion: 1; status: "candidate"; completeness: "unassessed"; inputAccounting: "constructed_candidate_only"; tokenFit: "unassessed";
  stage: MaintenanceRecorderStage; promptVersion: string; systemPrompt: string; body: string; requestBytes: number;
  tools: readonly StageTool[]; recorderRequest: MaintenanceRecorderRequest; inputInventory: readonly MaintenanceCandidateInventory[]; excluded: readonly never[];
}>;
const WIRE = 12 * 1024 * 1024, CANDIDATE = 8 * 1024 * 1024, REQUEST = 2 * 1024 * 1024;
// om-core prepare_maintenance_candidate, om-{observation,reflection}-maintenance-v1.
// Version pinning of the complete native assets, not independent schema semantics.
export const MAINTENANCE_FINGERPRINTS = Object.freeze({
  observation: Object.freeze({ prompt: "16996ba17fa001ac4053f72d515371cb32387a2c3f5219c761a344b231971b94", tools: "37d043e1a045cea97cf72d9b3ce7311b2933baaf3950f87766bd6ae444412b45" }),
  reflection: Object.freeze({ prompt: "06734b087ceb5e633860401834e54937e3bef8adb30028164032326c10d13cde", tools: "3559b3e647bee3249b796f371d7274f652880bdf05ea74607f39888775f1136c" }),
});
const sha = (v: string) => createHash("sha256").update(v).digest("hex");
const failure = (code: StageCode): MaintenanceCandidateResult => Object.freeze({ wireVersion: 1, status: "error", code });
export function freeze<T>(v: T): T { if (typeof v === "object" && v !== null) { Object.values(v).forEach(freeze); Object.freeze(v); } return v; }
// serde_json::Value objects use lexical keys. Struct record payloads retain coreRecord order.
export function valueWire(v: unknown): unknown {
  if ((JSON as typeof JSON & { isRawJSON(value: unknown): boolean }).isRawJSON(v)) return v;
  if (Array.isArray(v)) return v.map(valueWire);
  if (v !== null && typeof v === "object") return Object.fromEntries(Object.entries(v).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([k, x]) => [k, valueWire(x)]));
  return v;
}
const rawJson = JSON as typeof JSON & { rawJSON(value: string): unknown };
/** Source-aware parse preserves unsafe integer lexemes. The canonical roundtrip
 * refuses duplicate fields and alternative encodings before content is examined. */
export function canonicalBody(body: string): unknown {
  const parse = JSON.parse as (text: string, reviver: (key: string, value: unknown, context: { source?: string }) => unknown) => unknown;
  const parsed = parse(body, (_key, value, context) => typeof value === "number" && !Number.isSafeInteger(value) ? rawJson.rawJSON(context.source!) : value);
  if (JSON.stringify(parsed) !== body) invalid();
  return parsed;
}
function capture(input: unknown) {
  const r = plainData(input, ["snapshot", "bodies", "recordKind", "classificationMode", "pressureTokens", "targetTokens", "maxCandidates", "maxCandidateTextBytes", "maxOrientationRecords", "maxOrientationTextBytes", "maxOutputBytes"]);
  if ((r.recordKind !== "observation" && r.recordKind !== "reflection") || (r.classificationMode !== "not_configured" && r.classificationMode !== "required")) invalid();
  const pressureTokens = revision(r.pressureTokens, true), targetTokens = revision(r.targetTokens, true);
  if (BigInt(targetTokens) > BigInt(pressureTokens)) invalid();
  const captured = captureMemoryInput({ snapshot: r.snapshot, bodies: r.bodies });
  const options: Omit<MaintenanceCandidateRequest, keyof CapturedMemoryInput> = { recordKind: r.recordKind, classificationMode: r.classificationMode, pressureTokens, targetTokens,
    maxCandidates: limit(r.maxCandidates, 64), maxCandidateTextBytes: limit(r.maxCandidateTextBytes, 65536),
    maxOrientationRecords: limit(r.maxOrientationRecords, 64), maxOrientationTextBytes: limit(r.maxOrientationTextBytes, 65536), maxOutputBytes: limit(r.maxOutputBytes, REQUEST) };
  if (!options.maxOutputBytes) invalid();
  const json = JSON.stringify({ wireVersion: 1, operation: "maintenance_candidate", scope: captured.snapshot.scope, ...captured, ...options });
  fit(Buffer.byteLength(json), WIRE);
  return { ...captured, ...options, json };
}
/** Synchronous trusted-worker capture, identical validation to native preparation. */
export function captureMaintenanceRequest(input: MaintenanceCandidateRequest): MaintenanceCandidateRequest {
  const { json: _json, ...request } = capture(input);
  return freeze(request);
}
type Captured = ReturnType<typeof capture>;
function expected(c: Captured) {
  const bodies = new Map(c.bodies.map(b => [b.header.id, b.record]));
  const eligible = c.snapshot.active.filter(p => p.header.kind === c.recordKind), selected: PositionedRecord[] = [];
  let used = 0;
  for (const p of eligible) {
    if (selected.length === c.maxCandidates) break;
    const n = Buffer.byteLength(bodies.get(p.header.id)!.text);
    if (n <= c.maxCandidateTextBytes - used) { used += n; selected.push(p); }
  }
  selected.sort(comparePresentation);
  const ids = new Set(selected.map(p => p.header.id));
  const orientation = expectedOrientation(c, c.maxOrientationRecords, Math.min(c.maxOrientationTextBytes, 65536 - used)).selected.filter(p => !ids.has(p.header.id));
  const stage: MaintenanceRecorderStage = c.recordKind === "observation" ? "observation_maintenance" : "reflection_maintenance";
  const scope = c.snapshot.scope;
  const body = JSON.stringify({ format: "om-maintenance-input-v1", stage, classificationMode: "not_configured",
    memoryIdentity: valueWire({ scope, processingStart: c.snapshot.processingStart, cut: c.snapshot.cut, viewVersion: c.snapshot.viewVersion, snapshotDigest: snapshotDigest(c.snapshot) }),
    budget: valueWire({ pressureTokens: c.pressureTokens, targetTokens: c.targetTokens, estimatedTokens: Math.ceil(expectedRenderingBytes(c) / 4), rendererVersion: "om-memory-jsonl-v1", estimatorVersion: "utf8-ceil-div4-v1" }),
    selection: valueWire({ eligibleCandidateCount: eligible.length, selectedCandidateCount: selected.length, omittedCandidateCount: eligible.length - selected.length, selectedOrientationCount: orientation.length, unshownActiveCount: c.snapshot.active.length - selected.length - orientation.length }),
    records: selected.map(p => ({ id: p.header.id, recordKind: p.header.kind, contentDigest: p.header.payloadDigest, state: "active", sourceBounds: valueWire({ start: { ...p.bounds.start, segment: Number(p.bounds.start.segment) }, end: { ...p.bounds.end, segment: Number(p.bounds.end.segment) } }), record: canonicalBody(coreJson(coreRecord(bodies.get(p.header.id)!))) })),
    orientation: orientation.map(p => { const r = bodies.get(p.header.id)!, m = r.metadata; return valueWire({ id: p.header.id, recordKind: p.header.kind, text: r.text, contentDigest: p.header.payloadDigest, sourceTime: m.sourceTime, eventTime: m.eventTime, importance: m.importance, classification: m.admittedClassification }); }),
  });
  const wireReferences = selected.map(p => ({ kind: "full_read", scope, id: p.header.id, recordKind: p.header.kind, state: "active" }));
  const recorderRequest: MaintenanceRecorderRequest = { scope: policyScope(recorderScope(scope, true)), stage, references: selected.map(p => ({ scope: policyScope(recorderScope(scope, true)), id: p.header.id, recordKind: p.header.kind, state: "active" })) };
  captureMaintenanceRecorder(recorderRequest);
  const inventory = [...selected.map(p => ({ p, role: c.recordKind })), ...orientation.map(p => ({ p, role: "orientation" as const }))].map(({ p, role }) => ({ role, id: p.header.id, scope, contentDigest: p.header.payloadDigest, classification: { kind: "not_configured" } }));
  return { body, stage, recorderRequest, recorderWire: valueWire({ wireVersion: 1, scope, stage, references: wireReferences }), inventory: valueWire(inventory), inputInventory: inventory.map(i => ({ ...i, scope: policyScope(recorderScope(scope, true)) })) as MaintenanceCandidateInventory[] };
}
/** Pure transport correspondence only. No retained recorder or delivered-input claim. */
export async function prepareMaintenanceCandidate(native: (wire: string) => unknown, input: MaintenanceCandidateRequest): Promise<MaintenanceCandidateResult> {
  let c: Captured;
  try { c = capture(input); } catch (e) { return failure(safeCode(e, "INVALID_REQUEST")); }
  let reply: unknown;
  try { reply = await native(c.json); } catch (e) { return failure(safeCode(e, "NATIVE_FAILURE")); }
  try {
    const encoded = text(reply, CANDIDATE, false), parsed: unknown = JSON.parse(encoded);
    if (JSON.stringify(parsed) !== encoded) invalid();
    const marker = plainData(parsed, ["wireVersion", "status", "code", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"], ["code", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]);
    if (marker.wireVersion !== 1) invalid();
    if (marker.status === "error") {
      plainData(parsed, ["wireVersion", "status", "code"]);
      if (!STAGE_CODES.includes(marker.code as StageCode) || marker.code === "INVALID_REPLY") invalid();
      return failure(marker.code as StageCode);
    }
    const r = plainData(parsed, ["wireVersion", "status", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]);
    if (r.status !== "candidate" || r.completeness !== "unassessed" || r.inputAccounting !== "constructed_candidate_only" || r.tokenFit !== "unassessed" || c.classificationMode !== "not_configured") invalid();
    // Even unselected records must carry standalone not_configured evidence.
    for (const b of c.bodies) if (b.record.metadata.proposedClassification.kind !== "not_configured" || b.record.metadata.admittedClassification.kind !== "not_configured") invalid();
    const e = expected(c);
    if (r.stage !== e.stage || r.promptVersion !== `om-${c.recordKind}-maintenance-v1` || array(r.excluded, 0).length) invalid();
    const body = text(r.body, REQUEST, false); canonicalBody(body); if (body !== e.body) invalid();
    if (JSON.stringify(r.recorderRequest) !== JSON.stringify(e.recorderWire) || JSON.stringify(r.inputInventory) !== JSON.stringify(e.inventory)) invalid();
    const systemPrompt = text(r.systemPrompt, REQUEST, false), pins = MAINTENANCE_FINGERPRINTS[c.recordKind];
    if (sha(systemPrompt) !== pins.prompt) invalid();
    const tools = array(r.tools, 4); if (tools.length !== 4) invalid();
    const names = ["search_memory", "read_memory", `validate_${c.recordKind}_maintenance`, `record_${c.recordKind}_maintenance`];
    tools.forEach((v, i) => { const t = plainData(v, ["name", "description", "inputSchema"]); if (t.name !== names[i]) invalid(); text(t.description, 4096); });
    if (sha(JSON.stringify(tools)) !== pins.tools) invalid();
    const requestBytes = Buffer.byteLength(systemPrompt) + Buffer.byteLength(body) + Buffer.byteLength(JSON.stringify(tools));
    if (requestBytes !== r.requestBytes || requestBytes > c.maxOutputBytes) invalid();
    return freeze({ wireVersion: 1, status: "candidate", completeness: "unassessed", inputAccounting: "constructed_candidate_only", tokenFit: "unassessed", stage: e.stage, promptVersion: r.promptVersion as string, systemPrompt, body, requestBytes, tools: tools as unknown as StageTool[], recorderRequest: e.recorderRequest, inputInventory: e.inputInventory, excluded: [] });
  } catch { return failure("INVALID_REPLY"); }
}
function safeCode(e: unknown, fallback: StageCode): StageCode {
  if (typeof e === "object" && e !== null && !types.isProxy(e)) {
    const d = Object.getOwnPropertyDescriptor(e, "message");
    if (d && "value" in d && ["CAPACITY", "INVALID_REQUEST", "CANNOT_FIT"].includes(d.value)) return d.value;
  }
  return fallback;
}
