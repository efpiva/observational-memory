import { id, optionalId, plainData, text } from "./admission-wire.ts";
import { array, classification, invalid, source, timestamp } from "./recording-wire.ts";
import type { Classification } from "./policy/types.ts";
import type { EvidenceTimestamp, RecorderSource } from "./recording-wire.ts";

/** Immutable admitted record data, not a policy admission decision. */
export interface MemoryRecord {
  readonly id: string; readonly text: string;
  readonly metadata: { readonly sourceTime: EvidenceTimestamp; readonly eventTime: EvidenceTimestamp; readonly importance: "critical" | "high" | "medium" | "low"; readonly proposedClassification: Classification; readonly admittedClassification: Classification; readonly policyRevision: string | null; readonly explanation: string | null };
  readonly derivation: { readonly kind: "observation"; readonly sources: readonly RecorderSource[] }
    | { readonly kind: "consolidated_observation" | "reflection"; readonly observationIds: readonly string[] }
    | { readonly kind: "consolidated_reflection"; readonly reflectionIds: readonly string[] };
}
function ids(input: unknown): readonly string[] { const a = array(input, 128).map(id); if (!a.length || new Set(a).size !== a.length) invalid(); return Object.freeze(a); }
export function memoryRecord(input: unknown): MemoryRecord {
  const r = plainData(input, ["id", "text", "metadata", "derivation"]);
  const m = plainData(r.metadata, ["sourceTime", "eventTime", "importance", "proposedClassification", "admittedClassification", "policyRevision", "explanation"]);
  if (m.importance !== "critical" && m.importance !== "high" && m.importance !== "medium" && m.importance !== "low") invalid();
  const metadata = Object.freeze({ sourceTime: timestamp(m.sourceTime), eventTime: timestamp(m.eventTime), importance: m.importance, proposedClassification: classification(m.proposedClassification), admittedClassification: classification(m.admittedClassification), policyRevision: optionalId(m.policyRevision), explanation: m.explanation === null ? null : text(m.explanation, 512 * 1024, false) });
  const d = plainData(r.derivation, ["kind", "sources", "observationIds", "reflectionIds"], ["sources", "observationIds", "reflectionIds"]);
  let derivation: MemoryRecord["derivation"];
  if (d.kind === "observation") {
    plainData(r.derivation, ["kind", "sources"]);
    const sources = array(d.sources, 128).map(source);
    if (!sources.length || new Set(sources.map(s => s.entryId)).size !== sources.length) invalid();
    derivation = { kind: d.kind, sources: Object.freeze(sources) };
  } else if (d.kind === "reflection" || d.kind === "consolidated_observation") {
    plainData(r.derivation, ["kind", "observationIds"]); derivation = { kind: d.kind, observationIds: ids(d.observationIds) };
  } else if (d.kind === "consolidated_reflection") {
    plainData(r.derivation, ["kind", "reflectionIds"]); derivation = { kind: d.kind, reflectionIds: ids(d.reflectionIds) };
  } else invalid();
  return Object.freeze({ id: id(r.id), text: text(r.text, 64 * 1024), metadata, derivation: Object.freeze(derivation) });
}
export function memoryRecords(input: unknown): readonly MemoryRecord[] {
  const records = array(input, 64).map(memoryRecord);
  if (new Set(records.map(r => r.id)).size !== records.length || records.reduce((n,r) => n + Buffer.byteLength(r.text), 0) > 64 * 1024 || records.reduce((n,r) => n + Buffer.byteLength(JSON.stringify(coreRecord(r))) - 2 * recordDecimals(r), 0) > 512 * 1024) invalid();
  return Object.freeze(records);
}
// Exact fixed core serde projections for byte accounting and payload digest
// verification. Decimal values stay strings until lossless serialization below.
export function coreTime(t: EvidenceTimestamp): unknown { return t.kind === "unknown" ? "Unknown" : { UnixMillis: t.value }; }
export function coreSource(s: RecorderSource) { return { entry_id:s.entryId, content_digest:s.contentDigest, parent_entry_id:s.parentEntryId, sequence:s.sequence, timestamp:coreTime(s.timestamp) }; }
export function sourceDecimals(s: RecorderSource): number { return Number(s.sequence !== null) + Number(s.timestamp.kind === "unix_millis"); }
function capital(s: string): string { return s[0].toUpperCase()+s.slice(1); }
export function coreClassification(c: Classification): unknown {
  if (c.kind === "not_configured") return "NotConfigured";
  return { [c.kind === "classified" ? "Classified" : "Uncertain"]: { catalog_id:c.catalogId, label_ids:c.labelIds, basis:c.basis === null ? null : capital(c.basis), explanation:c.explanation } };
}
export function coreRecord(r: MemoryRecord): unknown {
  const m=r.metadata, d=r.derivation;
  const derivation = d.kind === "observation" ? { Observation:{sources:d.sources.map(coreSource)} } : d.kind === "consolidated_reflection" ? {ConsolidatedReflection:{reflection_ids:d.reflectionIds}} : { [d.kind === "reflection" ? "Reflection" : "ConsolidatedObservation"]:{observation_ids:d.observationIds}};
  return {id:r.id,text:r.text,metadata:{source_time:coreTime(m.sourceTime),event_time:coreTime(m.eventTime),importance:capital(m.importance),proposed_classification:coreClassification(m.proposedClassification),admitted_classification:coreClassification(m.admittedClassification),policy_revision:m.policyRevision,explanation:m.explanation},derivation};
}
/** Exact core serde payload for immutable digest verification. The only numeric
 * fields in coreRecord are source sequences and UnixMillis timestamps. Raw JSON
 * preserves their full u64/i64 range without rounding or touching string data. */
export function coreRecordPayload(r: MemoryRecord): string {
  return JSON.stringify(coreRecord(r), (key, value) =>
    (key === "sequence" || key === "UnixMillis") && typeof value === "string"
      ? (JSON as typeof JSON & { rawJSON(value: string): unknown }).rawJSON(value) : value);
}
export function recordDecimals(r: MemoryRecord): number { return Number(r.metadata.sourceTime.kind === "unix_millis") + Number(r.metadata.eventTime.kind === "unix_millis") + (r.derivation.kind === "observation" ? r.derivation.sources.reduce((n,s)=>n+sourceDecimals(s),0) : 0); }
