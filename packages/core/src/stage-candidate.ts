import { types } from "node:util";
import { id, plainData, text } from "./admission-wire.ts";
import { array, captureRecorder, classification, invalid, policyScope, scope, source, timestamp } from "./recording-wire.ts";
import type { EvidenceTimestamp, RecorderRequest, RecorderSource, RecorderStage } from "./recording-wire.ts";
import { captureSourceFields } from "./source-prepare.ts";
import type { ExcludedPaths, SourceFields } from "./source-prepare.ts";
import { paths } from "./source-json.ts";
import type { Classification, PolicyScope } from "./policy/types.ts";
const WIRE_BYTES = 8 * 1024 * 1024;
const MAX_BYTES = 2 * 1024 * 1024;
export const STAGE_CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "UNSUPPORTED_POLICY", "FOREIGN_SCOPE", "INVALID_REFERENCE", "DUPLICATE_REFERENCE", "UNRESOLVED_SOURCE", "CANNOT_FIT", "CAPACITY", "NATIVE_FAILURE", "INVALID_REPLY"] as const;
export type StageCode = typeof STAGE_CODES[number];
export interface MemoryView {
  readonly scope: PolicyScope; readonly id: string; readonly recordKind: "observation" | "reflection"; readonly text: string;
  readonly contentDigest: string; readonly sourceTime: EvidenceTimestamp; readonly eventTime: EvidenceTimestamp;
  readonly importance: "critical" | "high" | "medium" | "low"; readonly classification: Classification;
}
export interface CandidateSource { readonly fields: SourceFields; readonly scope: PolicyScope; readonly source: RecorderSource; readonly classification: Classification }
export interface CandidateProvenance { readonly kind: "historical_snapshot"; readonly acceptance: "acceptance_unknown" }
interface Common { readonly provenance?: CandidateProvenance; readonly scope: PolicyScope; readonly classificationMode: "not_configured" | "required"; readonly orientation: readonly MemoryView[]; readonly maxOutputBytes: number }
export type StageCandidateRequest = Common & ({ readonly stage: "observer"; readonly sources: readonly CandidateSource[] } | { readonly stage: "reflector"; readonly observations: readonly MemoryView[] });
export interface CandidateInventory { readonly role: "source" | "observation" | "orientation"; readonly id: string; readonly scope: PolicyScope; readonly contentDigest: string; readonly classification: Classification }
export interface StageTool { readonly name: string; readonly description: string; readonly inputSchema: Readonly<Record<string, unknown>> }
export type StageCandidateResult = Readonly<{ wireVersion: 1; status: "error"; code: StageCode }> | Readonly<{
  wireVersion: 1; status: "candidate"; completeness: "unassessed"; inputAccounting: "constructed_candidate_only"; tokenFit: "unassessed";
  stage: RecorderStage; promptVersion: string; systemPrompt: string; body: string; requestBytes: number;
  tools: readonly StageTool[]; recorderRequest: RecorderRequest; inputInventory: readonly CandidateInventory[]; excluded: readonly ExcludedPaths[];
}>;
const failure = (code: StageCode): StageCandidateResult => Object.freeze({ wireVersion: 1, status: "error", code });
type Data = Record<string, unknown>;
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
function deepFreeze<T>(value: T): T {
  if (typeof value === "object" && value !== null) { for (const v of Object.values(value)) deepFreeze(v); Object.freeze(value); }
  return value;
}
function view(input: unknown, wire: boolean) {
  const v = plainData(input, ["scope", "id", "recordKind", "text", "contentDigest", "sourceTime", "eventTime", "importance", "classification"]);
  if ((v.recordKind !== "observation" && v.recordKind !== "reflection") || !["critical", "high", "medium", "low"].includes(v.importance as string)) invalid();
  return { scope: scope(v.scope, wire), id: id(v.id), recordKind: v.recordKind, text: text(v.text, 65536), contentDigest: id(v.contentDigest), sourceTime: timestamp(v.sourceTime), eventTime: timestamp(v.eventTime), importance: v.importance, classification: classification(v.classification) };
}
function provenance(input: unknown): CandidateProvenance {
  const p = plainData(input, ["kind", "acceptance"]);
  if (p.kind !== "historical_snapshot" || p.acceptance !== "acceptance_unknown") invalid();
  return Object.freeze({ kind: "historical_snapshot", acceptance: "acceptance_unknown" });
}
function capture(input: unknown) {
  const r = plainData(input, ["scope", "stage", "classificationMode", "orientation", "maxOutputBytes", "provenance", "sources", "observations"], ["provenance", "sources", "observations"]);
  if (r.stage !== "observer" && r.stage !== "reflector") invalid();
  const evidenceKey = r.stage === "observer" ? "sources" : "observations";
  plainData(input, ["scope", "stage", "classificationMode", "orientation", "maxOutputBytes", "provenance", evidenceKey], ["provenance"]);
  const capturedProvenance = Object.hasOwn(r, "provenance") ? provenance(r.provenance) : undefined;
  if (r.classificationMode !== "not_configured" && r.classificationMode !== "required") invalid();
  if (typeof r.maxOutputBytes !== "number" || !Number.isInteger(r.maxOutputBytes) || r.maxOutputBytes < 1 || r.maxOutputBytes > MAX_BYTES) invalid();
  const capturedScope = scope(r.scope, false);
  const orientation = array(r.orientation, 64).map(v => view(v, false));
  if (capturedProvenance && orientation.length) invalid();
  const observations = r.stage === "reflector" ? array(r.observations, 64).map(v => view(v, false)) : [];
  const rawSources = r.stage === "observer" ? array(r.sources, 16).map(s => plainData(s, ["fields", "scope", "source", "classification"])) : [];
  const fields = r.stage === "observer" ? captureSourceFields(rawSources.map(s => s.fields)) : [];
  const sources = rawSources.map((s, i) => ({ fields: fields[i], scope: scope(s.scope, false), source: source(s.source), classification: classification(s.classification) }));
  const stage: RecorderStage = r.stage;
  const captured = { wireVersion: 1, scope: capturedScope, stage, ...(capturedProvenance ? { provenance: capturedProvenance } : {}), classificationMode: r.classificationMode, orientation, maxOutputBytes: r.maxOutputBytes, ...(r.stage === "observer" ? { sources } : { observations }) };
  const json = text(JSON.stringify(captured), WIRE_BYTES, false);
  return { ...captured, sources, observations, json };
}
function schemaObject(input: unknown): Data {
  const s = plainData(input, ["type", "properties", "required", "additionalProperties"]);
  if (s.type !== "object" || s.additionalProperties !== false) invalid();
  const p = s.properties;
  if (typeof p !== "object" || p === null || Array.isArray(p)) invalid();
  const required = array(s.required, 8).map(v => text(v, 64));
  if (new Set(required).size !== required.length || !same([...required].sort(), Object.keys(p).sort())) invalid();
  return p as Data;
}
function validateTools(input: unknown, stage: RecorderStage): readonly StageTool[] {
  const names = stage === "observer" ? ["validate_source_entry_ids", "record_observations"] : ["validate_supporting_observation_ids", "record_reflections"];
  const descriptions = ["Read-only check of exact supplied reference IDs; not authorization or semantic support", "Replace the complete staged proposal; not persistence or coverage"];
  const tools = array(input, 2); if (tools.length !== 2) invalid();
  const result = tools.map((t, i) => {
    const tool = plainData(t, ["name", "description", "inputSchema"]);
    if (tool.name !== names[i] || tool.description !== descriptions[i]) invalid();
    // Strict finite schema grammar. Rust remains the sole descriptor constructor.
    function check(s: unknown, depth = 0): void {
      if (depth > 12) invalid();
      const n = plainData(s, ["type", "properties", "required", "additionalProperties", "oneOf", "anyOf", "enum", "const", "items", "minItems", "maxItems", "uniqueItems", "minLength", "maxLength"], ["type", "properties", "required", "additionalProperties", "oneOf", "anyOf", "enum", "const", "items", "minItems", "maxItems", "uniqueItems", "minLength", "maxLength"]);
      if (!Object.keys(n).length) invalid();
      if (n.oneOf !== undefined || n.anyOf !== undefined) {
        const key = n.oneOf === undefined ? "anyOf" : "oneOf"; plainData(s, [key]);
        const variants = array(n[key], 3); if (variants.length < 2) invalid(); variants.forEach(v => check(v, depth + 1)); return;
      }
      if (n.type === "object") { const p = schemaObject(s); Object.values(p).forEach(v => check(v, depth + 1)); return; }
      if (n.type === "array") {
        plainData(s, ["type", "items", "minItems", "maxItems", "uniqueItems"], ["minItems", "uniqueItems"]);
        if (!Number.isInteger(n.maxItems) || (n.maxItems as number) < 1 || (n.maxItems as number) > 128 || (n.minItems !== undefined && n.minItems !== 0 && n.minItems !== 1) || (n.uniqueItems !== undefined && n.uniqueItems !== true)) invalid();
        check(n.items, depth + 1); return;
      }
      if (n.type === "string") {
        plainData(s, ["type", "minLength", "maxLength"], ["minLength"]);
        if ((n.minLength !== undefined && n.minLength !== 1) || !Number.isInteger(n.maxLength) || (n.maxLength as number) < 1 || (n.maxLength as number) > 65536) invalid(); return;
      }
      if (n.type === "null") { plainData(s, ["type"]); return; }
      if (n.const !== undefined) { plainData(s, ["const"]); text(n.const, 64); return; }
      plainData(s, ["enum"]); const values = array(n.enum, 4).map(v => text(v, 64)); if (!values.length || new Set(values).size !== values.length) invalid();
    }
    let schema = tool.inputSchema;
    if (i === 1) {
      // Only the canonical object-root wrapper. No arbitrary allOf grammar.
      const root = plainData(schema, ["type", "allOf"]);
      if (root.type !== "object") invalid();
      const conjunction = array(root.allOf, 1); if (conjunction.length !== 1) invalid();
      schema = conjunction[0];
    }
    check(schema);
    if (i === 0) { const props = schemaObject(schema); plainData(props, ["ids"]); }
    else {
      const union = plainData(schema, ["oneOf"]); const variants = array(union.oneOf, 2); if (variants.length !== 2) invalid();
      const complete = schemaObject(variants[0]); plainData(complete, ["outcome", "records"]);
      if (!same(complete.outcome, { const: "complete" })) invalid();
      const records = plainData(complete.records, ["type", "items", "maxItems"]); if (records.maxItems !== 64) invalid();
      plainData(schemaObject(records.items), ["text", "importance", "proposedClassification", stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]);
      const incomplete = schemaObject(variants[1]); plainData(incomplete, ["outcome"]);
      if (!same(incomplete.outcome, { enum: ["incomplete", "cannot_fit"] })) invalid();
    }
    return { name: names[i], description: descriptions[i], inputSchema: tool.inputSchema as Record<string, unknown> };
  });
  return deepFreeze(result);
}
/** Pure preparation only. Snapshot before awaits; never creates a retained recorder. */
export async function prepareStageCandidate(native: (wire: string) => unknown, input: StageCandidateRequest): Promise<StageCandidateResult> {
  let captured: ReturnType<typeof capture>;
  try { captured = capture(input); } catch { return failure("INVALID_REQUEST"); }
  let reply: unknown;
  try { reply = await native(captured.json); }
  catch (error) {
    if (typeof error === "object" && error !== null && !types.isProxy(error)) {
      const d = Object.getOwnPropertyDescriptor(error, "message");
      if (d && "value" in d && ["CAPACITY", "INVALID_REQUEST", "CANNOT_FIT"].includes(d.value)) return failure(d.value);
    }
    return failure("NATIVE_FAILURE");
  }
  try {
    const parsed: unknown = JSON.parse(text(reply, WIRE_BYTES, false));
    const marker = plainData(parsed, ["wireVersion", "status", "code", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"], ["code", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]);
    if (marker.wireVersion !== 1) invalid();
    if (marker.status === "error") {
      plainData(parsed, ["wireVersion", "status", "code"]);
      if (!STAGE_CODES.includes(marker.code as StageCode) || marker.code === "INVALID_REPLY") invalid();
      return failure(marker.code as StageCode);
    }
    const r = plainData(parsed, ["wireVersion", "status", "completeness", "inputAccounting", "tokenFit", "stage", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]);
    if (r.status !== "candidate" || r.completeness !== "unassessed" || r.inputAccounting !== "constructed_candidate_only" || r.tokenFit !== "unassessed" || r.stage !== captured.stage || r.promptVersion !== (captured.provenance ? `om-${captured.stage}-historical-v2` : `om-${captured.stage}-v4`) || captured.classificationMode !== "not_configured") invalid();
    const systemPrompt = text(r.systemPrompt, MAX_BYTES); const body = text(r.body, MAX_BYTES);
    const tools = validateTools(r.tools, captured.stage);
    const requestBytes = Buffer.byteLength(systemPrompt) + Buffer.byteLength(body) + Buffer.byteLength(JSON.stringify(r.tools));
    if (requestBytes !== r.requestBytes || requestBytes > captured.maxOutputBytes) invalid();
    const expectedRefs = captured.stage === "observer" ? captured.sources.map(s => ({ kind: "source", scope: s.scope, source: s.source })) : captured.observations.map(v => ({ kind: "memory", scope: v.scope, id: v.id, recordKind: v.recordKind }));
    const recorderWire = plainData(r.recorderRequest, ["wireVersion", "scope", "stage", "references"]); if (recorderWire.wireVersion !== 1) invalid();
    const scopeForTs = (s: unknown) => policyScope(scope(s, true));
    const refs = array(recorderWire.references, 128).map(ref => {
      const t = plainData(ref, ["kind", "scope", "source", "id", "recordKind"], ["source", "id", "recordKind"]);
      if (t.kind === "source") { plainData(ref, ["kind", "scope", "source"]); return { kind: "source", scope: scopeForTs(t.scope), source: source(t.source) }; }
      plainData(ref, ["kind", "scope", "id", "recordKind"]); if (t.kind !== "memory" || t.recordKind !== "observation") invalid();
      return { kind: "memory", scope: scopeForTs(t.scope), id: id(t.id), recordKind: t.recordKind };
    });
    const recorderRequest = { scope: scopeForTs(recorderWire.scope), stage: recorderWire.stage, references: refs } as RecorderRequest;
    const recorder = captureRecorder(recorderRequest);
    const expectedRecorder = captureRecorder({ scope: policyScope(captured.scope), stage: captured.stage, references: expectedRefs.map(ref => ({ ...ref, scope: policyScope(ref.scope) })) });
    if (recorder.json !== expectedRecorder.json) invalid();
    const expectedInventory = [
      ...captured.sources.map(s => ({ role: "source", id: s.source.entryId, scope: s.scope, contentDigest: s.source.contentDigest, classification: s.classification })),
      ...captured.observations.map(v => ({ role: "observation", id: v.id, scope: v.scope, contentDigest: v.contentDigest, classification: v.classification })),
      ...captured.orientation.map(v => ({ role: "orientation", id: v.id, scope: v.scope, contentDigest: v.contentDigest, classification: v.classification })),
    ];
    const inventory = array(r.inputInventory, 128).map((value, i) => {
      const v = plainData(value, ["role", "id", "scope", "contentDigest", "classification"]);
      const normalized = { role: v.role, id: id(v.id), scope: scope(v.scope, true), contentDigest: id(v.contentDigest), classification: classification(v.classification) };
      if (!same(normalized, expectedInventory[i]) || normalized.classification.kind !== "not_configured") invalid();
      return { ...normalized, scope: policyScope(normalized.scope) } as CandidateInventory;
    });
    if (inventory.length !== expectedInventory.length) invalid();
    const b = plainData(JSON.parse(body), ["format", "stage", "classificationMode", "orientation", ...(captured.provenance ? ["provenance"] : []), ...(captured.stage === "observer" ? ["sourceFields", "sourceMetadata"] : ["observations"])]);
    if (captured.provenance && !same(provenance(b.provenance), captured.provenance)) invalid();
    if (b.format !== "om-stage-input-v1" || b.stage !== captured.stage || b.classificationMode !== "not_configured") invalid();
    const bodyView = (v: ReturnType<typeof view>) => { const { scope: _scope, ...rest } = v; return rest; };
    const checkViews = (values: unknown, expected: ReturnType<typeof view>[]) => {
      const actual = array(values, 64).map(value => {
        const v = plainData(value, ["id", "recordKind", "text", "contentDigest", "sourceTime", "eventTime", "importance", "classification"]);
        return bodyView(view({ scope: captured.scope, ...v }, true));
      });
      if (!same(actual, expected.map(bodyView))) invalid();
    };
    checkViews(b.orientation, captured.orientation);
    if (captured.stage === "reflector") checkViews(b.observations, captured.observations);
    else {
      const envelope = plainData(b.sourceFields, ["format", "sources"]); if (envelope.format !== "om-source-fields-v1") invalid();
      const returned = array(envelope.sources, 16); if (returned.length !== captured.sources.length) invalid();
      returned.forEach((value, i) => {
        const s = plainData(value, ["sourceId", "fields"]); const expected = captured.sources[i].fields;
        if (s.sourceId !== expected.sourceId) invalid();
        const fields = array(s.fields, 512); if (fields.length !== expected.valuePaths.length) invalid();
        fields.forEach((value, j) => { const f = plainData(value, ["path", "valueJson"]); if (!same(paths([f.path])[0], expected.valuePaths[j])) invalid(); JSON.parse(text(f.valueJson, MAX_BYTES, false)); });
      });
      const metadata = array(b.sourceMetadata, 16).map(value => { const s = plainData(value, ["sourceId", "timestamp", "classification"]); return { sourceId: id(s.sourceId), timestamp: timestamp(s.timestamp), classification: classification(s.classification) }; });
      if (!same(metadata, captured.sources.map(s => ({ sourceId: s.source.entryId, timestamp: s.source.timestamp, classification: s.classification })))) invalid();
    }
    const excluded = array(r.excluded, 16).map((value, i) => {
      const e = plainData(value, ["sourceId", "paths"]); const expected = captured.sources[i]?.fields;
      const actual = paths(e.paths); if (!expected || e.sourceId !== expected.sourceId || !same(actual, expected.excludedPaths)) invalid();
      return { sourceId: expected.sourceId, paths: actual };
    });
    if (excluded.length !== captured.sources.length) invalid();
    return deepFreeze({ wireVersion: 1, status: "candidate", completeness: "unassessed", inputAccounting: "constructed_candidate_only", tokenFit: "unassessed", stage: captured.stage, promptVersion: r.promptVersion as string, systemPrompt, body, requestBytes, tools, recorderRequest, inputInventory: inventory, excluded });
  } catch { return failure("INVALID_REPLY"); }
}
