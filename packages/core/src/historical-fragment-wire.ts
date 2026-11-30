import { createHash } from "node:crypto";
import { counter, plainData, text, scopeKeys } from "./admission-wire.ts";
import { array, invalid, same } from "./recording-wire.ts";
import { digest } from "./stage-store-wire.ts";
import { paths } from "./source-json.ts";
import type { JsonPath } from "./source-json.ts";
import { captureSourceFields } from "./source-prepare.ts";
import type { SourceFields } from "./source-prepare.ts";
import { scope as parseScope } from "./runtime-store-wire.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";
import { historicalCoreJson as coreJson, coreDescriptor, coreSourceHeader, entry, entryHeader, historicalDescriptor, numeric, sourceHeader } from "./historical-store-wire.ts";
import type { HistoricalDescriptor, HistoricalEntry, HistoricalSourceHeader } from "./historical-store-wire.ts";

export const HISTORICAL_FRAGMENT_PROFILE = "openclaw-2026.11.5/historical-event-v1";
export const FRAGMENT_REQUEST_BYTES = 16 * 1024 * 1024, FRAGMENT_REPLY_BYTES = 8 * 1024 * 1024;
const RAW = 2 * 1024 * 1024, BODY = 65536;
const hash = (domain: string, value: string) => createHash("sha256").update(domain).update(value).digest("hex");
const eq = (a: unknown, b: unknown) => { if (!same(a, b)) invalid(); };
const n = (v: unknown, max: number, positive = false) => counter(v, String(max), positive);
const freezePaths = (v: unknown): readonly JsonPath[] => Object.freeze(paths(v).map(p => Object.freeze(p)));
export interface HistoricalFragmentField { readonly path: JsonPath; readonly rawValueBytes: string; readonly fieldDigest: string }
export type HistoricalCoveragePart = { readonly kind: "whole_json"; readonly fieldIndex: string }
  | { readonly kind: "json_string_slice"; readonly fieldIndex: string; readonly start: string; readonly end: string; readonly total: string; readonly sliceDigest: string };
export interface HistoricalFragmentRange { readonly start: string; readonly end: string }
export interface HistoricalFragmentManifest {
  readonly format: "om-historical-fragment-plan-v1" | "om-historical-fragment-plan-v2"; readonly selectionProfile: typeof HISTORICAL_FRAGMENT_PROFILE;
  readonly fragmentationProfile: "raw-json-string-v1" | "installed-source-envelope-v1"; readonly bodyLimit: string;
  readonly descriptor: HistoricalDescriptor; readonly parent: HistoricalSourceHeader;
  readonly objectPaths: readonly JsonPath[]; readonly fields: readonly HistoricalFragmentField[]; readonly excludedPaths: readonly JsonPath[];
  readonly contextFieldIndices: readonly string[]; readonly coverageParts: readonly HistoricalCoveragePart[]; readonly fragmentRanges: readonly HistoricalFragmentRange[];
}
export interface HistoricalFragmentPlan { readonly manifest: HistoricalFragmentManifest; readonly manifestDigest: string; readonly fragments: readonly { readonly fragmentId: string; readonly bodyDigest: string; readonly bodyBytes: string }[] }
export interface PlanHistoricalFragmentsRequest { readonly scope: RuntimeScope; readonly descriptor: HistoricalDescriptor; readonly entry: HistoricalEntry; readonly selection: SourceFields; readonly selectionProfile: typeof HISTORICAL_FRAGMENT_PROFILE; readonly contextPaths: readonly JsonPath[]; readonly sourceEnvelopeMaxBytes?: string }
export interface RenderHistoricalFragmentRequest extends Omit<PlanHistoricalFragmentsRequest, "sourceEnvelopeMaxBytes"> { readonly plan: HistoricalFragmentPlan; readonly fragmentIndex: string }
export interface HistoricalFragmentInput { readonly descriptor: HistoricalDescriptor; readonly expectedStageRevision: string; readonly entry: HistoricalEntry; readonly plan: HistoricalFragmentPlan; readonly fragmentIndex: string }
export interface HistoricalRenderedFragment { readonly body: string; readonly bodyBytes: string; readonly bodyDigest: string }
export type FragmentOperation = "plan_historical_fragments" | "render_historical_fragment";
export interface CapturedFragmentRequest { readonly json: string; readonly operation: FragmentOperation; readonly input: PlanHistoricalFragmentsRequest | RenderHistoricalFragmentRequest }

/** Canonical core projection for identity only, never raw extraction or partition planning. */
export function coreFragmentManifest(m: HistoricalFragmentManifest) {
  return { format: m.format, selection_profile: m.selectionProfile, fragmentation_profile: m.fragmentationProfile, body_limit: numeric(m.bodyLimit),
    descriptor: coreDescriptor(m.descriptor), parent: coreSourceHeader(m.parent), object_paths: m.objectPaths,
    fields: m.fields.map(f => ({ path: f.path, raw_value_bytes: numeric(f.rawValueBytes), field_digest: f.fieldDigest })), excluded_paths: m.excludedPaths,
    context_field_indices: m.contextFieldIndices.map(numeric), coverage_parts: m.coverageParts.map(p => p.kind === "whole_json"
      ? { kind: p.kind, field_index: numeric(p.fieldIndex) }
      : { kind: p.kind, field_index: numeric(p.fieldIndex), start: numeric(p.start), end: numeric(p.end), total: numeric(p.total), slice_digest: p.sliceDigest }),
    fragment_ranges: m.fragmentRanges.map(r => ({ start: numeric(r.start), end: numeric(r.end) })) };
}
/** Source-free stored reads validate metadata identity, not absent raw bodies. */
export function historicalFragmentPlan(v: unknown, s: RuntimeScope): HistoricalFragmentPlan {
  const p = plainData(v, ["manifest", "manifestDigest", "fragments"]), m = plainData(p.manifest, ["format", "selectionProfile", "fragmentationProfile", "bodyLimit", "descriptor", "parent", "objectPaths", "fields", "excludedPaths", "contextFieldIndices", "coverageParts", "fragmentRanges"]);
  if (m.selectionProfile !== HISTORICAL_FRAGMENT_PROFILE) invalid();
  const bodyLimit = n(m.bodyLimit, BODY, true);
  if (!(m.format === "om-historical-fragment-plan-v1" && m.fragmentationProfile === "raw-json-string-v1" && bodyLimit === "65536")
    && !(m.format === "om-historical-fragment-plan-v2" && m.fragmentationProfile === "installed-source-envelope-v1")) invalid();
  const descriptor = historicalDescriptor(m.descriptor, s), parent = sourceHeader(m.parent, descriptor), objectPaths = freezePaths(m.objectPaths), excludedPaths = freezePaths(m.excludedPaths);
  if (BigInt(parent.encodedBytes) + 1n > BigInt(descriptor.expectedEncodedBytes)) invalid();
  const fields = Object.freeze(array(m.fields, 512).map(v => { const f = plainData(v, ["path", "rawValueBytes", "fieldDigest"]); return Object.freeze({ path: freezePaths([f.path])[0], rawValueBytes: n(f.rawValueBytes, RAW, true), fieldDigest: digest(f.fieldDigest) }); }));
  if (!fields.length || fields.length + objectPaths.length + excludedPaths.length > 512 || fields.reduce((sum, f) => sum + BigInt(f.rawValueBytes), 0n) > BigInt(RAW)) invalid();
  // Reuse the source selection's path-partition rules without inventing source bytes.
  captureSourceFields([{ sourceId: parent.source.entryId, capturedJson: "{}", objectPaths, valuePaths: fields.map(f => f.path), excludedPaths }]);
  const contextFieldIndices = Object.freeze(array(m.contextFieldIndices, 32).map(v => n(v, fields.length - 1)));
  if (new Set(contextFieldIndices).size !== contextFieldIndices.length) invalid();
  const coverageParts = Object.freeze(array(m.coverageParts, 4096).map(v => {
    const p = plainData(v, ["kind", "fieldIndex", "start", "end", "total", "sliceDigest"], ["start", "end", "total", "sliceDigest"]), fieldIndex = n(p.fieldIndex, fields.length - 1);
    if (p.kind === "whole_json") { plainData(v, ["kind", "fieldIndex"]); return Object.freeze({ kind: p.kind, fieldIndex }); }
    plainData(v, ["kind", "fieldIndex", "start", "end", "total", "sliceDigest"]);
    if (p.kind !== "json_string_slice") invalid();
    const start = n(p.start, RAW), end = n(p.end, RAW, true), total = n(p.total, RAW, true), sliceDigest = digest(p.sliceDigest);
    if (BigInt(start) >= BigInt(end) || BigInt(end) > BigInt(total) || BigInt(total) + 2n !== BigInt(fields[Number(fieldIndex)].rawValueBytes)) invalid();
    return Object.freeze({ kind: p.kind, fieldIndex, start, end, total, sliceDigest });
  }));
  // Every selected field is covered exactly once in order, or by a contiguous complete slice run.
  let at = 0;
  for (let field = 0; field < fields.length; field++) {
    const first = coverageParts[at]; if (!first || first.fieldIndex !== String(field)) invalid();
    if (first.kind === "whole_json") { at++; continue; }
    let end = "0";
    while (coverageParts[at]?.fieldIndex === String(field)) {
      const p = coverageParts[at++]; if (p.kind !== "json_string_slice" || p.start !== end || p.total !== first.total) invalid(); end = p.end;
    }
    if (end !== first.total) invalid();
  }
  if (at !== coverageParts.length) invalid();
  let end = "0";
  const fragmentRanges = Object.freeze(array(m.fragmentRanges, 1024).map(v => { const r = plainData(v, ["start", "end"]), start = n(r.start, coverageParts.length), next = n(r.end, coverageParts.length, true); if (start !== end || BigInt(start) >= BigInt(next)) invalid(); end = next; return Object.freeze({ start, end: next }); }));
  if (!fragmentRanges.length || end !== String(coverageParts.length)) invalid();
  const manifest: HistoricalFragmentManifest = Object.freeze({ format: m.format, selectionProfile: m.selectionProfile, fragmentationProfile: m.fragmentationProfile as HistoricalFragmentManifest["fragmentationProfile"], bodyLimit, descriptor, parent, objectPaths, fields, excludedPaths, contextFieldIndices, coverageParts, fragmentRanges });
  const payload = coreJson(coreFragmentManifest(manifest)); if (Buffer.byteLength(payload) > RAW) invalid();
  const manifestDigest = digest(p.manifestDigest); if (manifestDigest !== hash("om-historical-fragment-manifest-v1\0", payload)) invalid();
  const fragments = Object.freeze(array(p.fragments, 1024).map((v, index) => { const f = plainData(v, ["fragmentId", "bodyDigest", "bodyBytes"]), expected = `historical-fragment:${hash("om-historical-fragment-id-v1\0", JSON.stringify([manifestDigest, index]))}`; if (f.fragmentId !== expected) invalid(); return Object.freeze({ fragmentId: expected, bodyDigest: digest(f.bodyDigest), bodyBytes: n(f.bodyBytes, BODY, true) }); }));
  if (fragments.length !== fragmentRanges.length) invalid();
  const plan = Object.freeze({ manifest, manifestDigest, fragments });
  if (Buffer.byteLength(coreJson({ manifest: coreFragmentManifest(manifest), manifest_digest: manifestDigest, fragments: fragments.map(f => ({ fragment_id: f.fragmentId, body_digest: f.bodyDigest, body_bytes: numeric(f.bodyBytes) })) })) > RAW + 256 * 1024) invalid();
  return plan;
}
function bindPlan(p: HistoricalFragmentPlan, d: HistoricalDescriptor, e: HistoricalEntry): void { eq(p.manifest.descriptor, d); eq(p.manifest.parent, entryHeader(e)); }
export function historicalFragmentInput(v: unknown, s: RuntimeScope): HistoricalFragmentInput {
  const i = plainData(v, ["descriptor", "expectedStageRevision", "entry", "plan", "fragmentIndex"]), descriptor = historicalDescriptor(i.descriptor, s), e = entry(i.entry, descriptor), plan = historicalFragmentPlan(i.plan, s), expectedStageRevision = counter(i.expectedStageRevision, "9223372036854775807"), fragmentIndex = n(i.fragmentIndex, plan.fragments.length - 1);
  bindPlan(plan, descriptor, e);
  if (expectedStageRevision === "0" && (e.ordinal !== "0" || fragmentIndex !== "0")) invalid();
  return Object.freeze({ descriptor, expectedStageRevision, entry: e, plan, fragmentIndex });
}
export function captureFragmentRequest(operation: FragmentOperation, v: unknown): CapturedFragmentRequest {
  const r = plainData(v, ["scope", "descriptor", "entry", "selection", "selectionProfile", "contextPaths", ...(operation === "render_historical_fragment" ? ["plan", "fragmentIndex"] : ["sourceEnvelopeMaxBytes"])], operation === "plan_historical_fragments" ? ["sourceEnvelopeMaxBytes"] : []);
  const scope = Object.freeze(parseScope(r.scope)), descriptor = historicalDescriptor(r.descriptor, scope), e = entry(r.entry, descriptor), selected = captureSourceFields([r.selection])[0];
  const selection: SourceFields = Object.freeze({ ...selected, objectPaths: freezePaths(selected.objectPaths), valuePaths: freezePaths(selected.valuePaths), excludedPaths: freezePaths(selected.excludedPaths) }), contextPaths = freezePaths(r.contextPaths);
  if (r.selectionProfile !== HISTORICAL_FRAGMENT_PROFILE || selection.sourceId !== e.source.entryId || selection.capturedJson !== e.rawJson || contextPaths.length > 32 || new Set(contextPaths.map(p => JSON.stringify(p))).size !== contextPaths.length || contextPaths.some(p => !selection.valuePaths.some(v => same(v, p)))) invalid();
  const base: PlanHistoricalFragmentsRequest = Object.freeze({ scope, descriptor, entry: e, selection, selectionProfile: r.selectionProfile, contextPaths,
    ...(operation === "plan_historical_fragments" && Object.hasOwn(r, "sourceEnvelopeMaxBytes") ? { sourceEnvelopeMaxBytes: n(r.sourceEnvelopeMaxBytes, BODY, true) } : {}) });
  let input: PlanHistoricalFragmentsRequest | RenderHistoricalFragmentRequest = base;
  if (operation === "render_historical_fragment") {
    const plan = historicalFragmentPlan(r.plan, scope), fragmentIndex = n(r.fragmentIndex, plan.fragments.length - 1); bindSelection(plan, base);
    input = Object.freeze({ ...base, plan, fragmentIndex });
  }
  const json = JSON.stringify({ wireVersion: 1, operation, ...input }); if (Buffer.byteLength(json) > FRAGMENT_REQUEST_BYTES) invalid();
  return Object.freeze({ json, operation, input });
}
function bindSelection(plan: HistoricalFragmentPlan, input: PlanHistoricalFragmentsRequest): void {
  bindPlan(plan, input.descriptor, input.entry);
  eq(plan.manifest.objectPaths, input.selection.objectPaths); eq(plan.manifest.fields.map(f => f.path), input.selection.valuePaths); eq(plan.manifest.excludedPaths, input.selection.excludedPaths);
  eq(plan.manifest.contextFieldIndices.map(i => plan.manifest.fields[Number(i)].path), input.contextPaths);
}
export function renderedFragment(v: unknown, input: RenderHistoricalFragmentRequest): HistoricalRenderedFragment {
  const r = plainData(v, ["body", "bodyBytes", "bodyDigest"]), body = text(r.body, BODY, false), bodyBytes = n(r.bodyBytes, BODY, true), bodyDigest = digest(r.bodyDigest);
  const index = Number(input.fragmentIndex), plan = input.plan, expected = plan.fragments[index];
  if (bodyBytes !== String(Buffer.byteLength(body)) || bodyDigest !== hash("om-historical-fragment-body-v1\0", body)) invalid(); eq({ bodyBytes, bodyDigest }, { bodyBytes: expected.bodyBytes, bodyDigest: expected.bodyDigest });
  const b = plainData(JSON.parse(body), ["format", "parentSourceId", "parentContentDigest", "fragmentIndex", "guidance", "contextFields", "fields"]);
  if (b.format !== "om-historical-source-fragment-v1" || b.parentSourceId !== input.entry.source.entryId || b.parentContentDigest !== input.entry.source.contentDigest || b.fragmentIndex !== index || b.guidance !== "These are portions of one historical event, not proof the entire event was examined. Adjacent portions may carry qualifications. Repeated context is not additional coverage; string slices are not original complete values.") invalid();
  const contexts = array(b.contextFields, 32); if (contexts.length !== plan.manifest.contextFieldIndices.length || Buffer.byteLength(JSON.stringify({ contextFields: contexts })) > 8192) invalid();
  contexts.forEach((v, i) => { const c = plainData(v, ["path", "kind", "valueJson"]), f = plan.manifest.fields[Number(plan.manifest.contextFieldIndices[i])]; eq(freezePaths([c.path])[0], f.path); if (c.kind !== "repeated_context") invalid(); checkValue(c.valueJson, f); });
  const range = plan.manifest.fragmentRanges[index], parts = plan.manifest.coverageParts.slice(Number(range.start), Number(range.end)), fields = array(b.fields, 4096); if (fields.length !== parts.length) invalid();
  fields.forEach((v, i) => {
    const p = parts[i], f = plan.manifest.fields[Number(p.fieldIndex)];
    if (p.kind === "whole_json") { const r = plainData(v, ["kind", "path", "valueJson"]); if (r.kind !== p.kind) invalid(); eq(freezePaths([r.path])[0], f.path); checkValue(r.valueJson, f); }
    else {
      const r = plainData(v, ["kind", "path", "sliceJson", "start", "end", "total"]); if (r.kind !== p.kind || r.start !== Number(p.start) || r.end !== Number(p.end) || r.total !== Number(p.total)) invalid(); eq(freezePaths([r.path])[0], f.path);
      const raw = text(r.sliceJson, BODY, false); if (typeof JSON.parse(raw) !== "string" || raw[0] !== '"' || raw.at(-1) !== '"') invalid();
      const interior = raw.slice(1, -1); if (Buffer.byteLength(interior) !== Number(p.end) - Number(p.start) || hash("om-historical-fragment-slice-v1\0", interior) !== p.sliceDigest) invalid();
    }
  });
  return Object.freeze({ body, bodyBytes, bodyDigest });
}
function checkValue(v: unknown, f: HistoricalFragmentField): void { const raw = text(v, RAW, false); JSON.parse(raw); if (String(Buffer.byteLength(raw)) !== f.rawValueBytes || hash("om-historical-fragment-field-v1\0", raw) !== f.fieldDigest) invalid(); }
export function validateFragmentResult(v: unknown, c: CapturedFragmentRequest): HistoricalFragmentPlan | HistoricalRenderedFragment {
  if (c.operation === "render_historical_fragment") return renderedFragment(v, c.input as RenderHistoricalFragmentRequest);
  const plan = historicalFragmentPlan(v, c.input.scope); bindSelection(plan, c.input);
  const ceiling = (c.input as PlanHistoricalFragmentsRequest).sourceEnvelopeMaxBytes;
  if (ceiling === undefined ? plan.manifest.format !== "om-historical-fragment-plan-v1"
    : plan.manifest.format !== "om-historical-fragment-plan-v2" || plan.manifest.bodyLimit !== ceiling) invalid();
  return plan;
}
export function validateFragmentScope(v: unknown, s: RuntimeScope): RuntimeScope { const r = Object.freeze(parseScope(v)); for (const key of scopeKeys) if (r[key] !== s[key]) invalid(); return r; }
