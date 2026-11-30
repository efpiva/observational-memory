// Internal draft conversion only. No issuance, admission, recorder or writer.
import type { NativeBinding } from "./bridge.ts";
import { id, plainData } from "./admission-wire.ts";
import { array, classification } from "./recording-wire.ts";
import { isDeepStrictEqual as same } from "node:util";
import type { Admission } from "./policy/types.ts";
import type { MemoryRecord } from "./memory-record-wire.ts";
import type { EvidenceTimestamp } from "./recording-wire.ts";
import { captureInstalledMaintenance, validateInstalledMaintenance } from "./owner-maintenance-candidate.ts";
import type { InstalledMaintenanceCandidateRequest, OwnerMaintenanceCandidate } from "./owner-maintenance-candidate.ts";
import { captureOwnerFullReads, registeredOwnerInventory, validateOwnerMaintenanceReply } from "./owner-maintenance-recording-wire.ts";
import type { CapturedOwnerMaintenanceRecorder, OwnerFullReadInput, OwnerMaintenanceFinishResult } from "./owner-maintenance-recording-wire.ts";
import type { OwnerMaintenanceAttempt } from "./owner-maintenance-wire.ts";
import { captureOwnerMaintenanceComparison, validateOwnerMaintenanceComparisonReply } from "./owner-maintenance-comparison.ts";
import { freeze } from "./maintenance-candidate.ts";

const refuse = (): never => { throw Error("OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED"); };
function equal(a: unknown, b: unknown) { if (!same(a, b)) return refuse(); }
// Legacy maintenance semantics: consensus among immediate parents only; unknown
// or differing instants never become a wall-clock or an inferred historical time.
function sharedTime(values: readonly EvidenceTimestamp[]): EvidenceTimestamp {
  const first = values[0];
  return first?.kind === "unix_millis" && values.every(v => same(v, first)) ? first : { kind: "unknown" };
}
export interface OwnerMaintenanceFinalizationInput {
  readonly request: InstalledMaintenanceCandidateRequest;
  readonly candidate: OwnerMaintenanceCandidate;
  readonly draft: OwnerMaintenanceFinishResult;
  /** The consuming invocation's compact inventory, not a catalog of re-reads.
   * Start with constructor citable references; extend only after full delivery. */
  readonly recorded: CapturedOwnerMaintenanceRecorder;
  readonly fullReads: readonly OwnerFullReadInput[];
  readonly attempt: OwnerMaintenanceAttempt;
  readonly batchId: string;
  readonly additionIds: readonly { readonly localKey: string; readonly id: string }[];
  readonly admissions: readonly { readonly localKey: string; readonly admission: Admission }[];
  readonly policyRevision: string;
}
function prepare(input: OwnerMaintenanceFinalizationInput) {
  const request = captureInstalledMaintenance(input.request);
  // Reuse exact candidate correspondence, including roles and target, without
  // parsing model-body lexemes or inventing a source scope for owner records.
  const { recorder: _recorder, ...candidateData } = input.candidate as OwnerMaintenanceCandidate & { recorder?: unknown };
  const { candidate, captured } = validateInstalledMaintenance(JSON.stringify(candidateData), request);
  const recorded = plainData(input.recorded, ["binding", "active", "references"]);
  equal(recorded.binding, captured.binding); equal(recorded.active, captured.active);
  const references = array(recorded.references, 128) as CapturedOwnerMaintenanceRecorder["references"];
  equal(references.slice(0, captured.references.length), captured.references);
  const inventory = { ...captured, references: registeredOwnerInventory(captured, references.slice(captured.references.length)) };
  equal(inventory.references, references);
  const draft = validateOwnerMaintenanceReply(JSON.stringify(input.draft), "finish", inventory, "clean");
  if (draft.status !== "draft" || input.attempt.kind !== captured.binding.recordKind) return refuse();
  const used = new Set<string>();
  draft.additions.forEach(a => a.parents.forEach(r => used.add(r.id)));
  draft.changes.forEach(c => { used.add(c.target.id); if (c.action.action === "remove") c.action.replacements.forEach(r => { if (r.kind === "existing") used.add(r.reference.id); }); });
  const reads = new Map<string, OwnerFullReadInput>();
  for (const raw of array(input.fullReads, 128)) {
    const r = plainData(raw, ["membership", "body"]), b = plainData(r.body, ["header", "record"]);
    const key = id(plainData(b.header, ["owner", "birthWindow", "createdAtMs", "id", "kind", "createdRevision", "appendOrdinal", "admittedClassification", "payloadDigest", "lineage", "integrityDigest"]).id);
    if (reads.has(key)) return refuse(); reads.set(key, raw as OwnerFullReadInput);
  }
  // A re-read alone grants nothing. The reference computed by the strict read
  // codec must equal both the same-invocation inventory and the clean draft.
  const selected = captureOwnerFullReads([...used].map(key => reads.get(key) ?? refuse()), inventory);
  selected.references.forEach(r => equal(r, inventory.references.find(v => v.id === r.id)));
  const byId = new Map(selected.reads.map(r => [r.body.header.id, r.body.record]));
  const keys = new Set(draft.additions.map(a => a.localKey)), ids = new Map<string, string>();
  const existing = new Set([...request.snapshot.active.map(p => p.header.id), ...references.map(r => r.id), ...reads.keys()]);
  const issued = new Set<string>();
  for (const value of array(input.additionIds, 64)) {
    const v = plainData(value, ["localKey", "id"]), key = id(v.localKey), finalId = id(v.id);
    if (!keys.has(key) || ids.has(key) || issued.has(finalId) || keys.has(finalId) || existing.has(finalId)) return refuse();
    ids.set(key, finalId); issued.add(finalId);
  }
  if (ids.size !== keys.size) return refuse();
  const admissions = new Map<string, Admission>();
  for (const value of array(input.admissions, 64)) {
    const v = plainData(value, ["localKey", "admission"]), key = id(v.localKey), a = plainData(v.admission, ["proposed", "admitted"]);
    if (!keys.has(key) || admissions.has(key)) return refuse();
    admissions.set(key, Object.freeze({ proposed: classification(a.proposed), admitted: classification(a.admitted) }));
  }
  if (admissions.size !== keys.size) return refuse();
  const policyRevision = id(input.policyRevision), batchId = id(input.batchId);
  const additions: MemoryRecord[] = draft.additions.map(a => {
    const admission = admissions.get(a.localKey)!; equal(admission.proposed, a.proposedClassification);
    const parents = a.parents.map(r => byId.get(r.id) ?? refuse());
    return { id: ids.get(a.localKey)!, text: a.text, derivation: captured.binding.recordKind === "observation"
      ? { kind: "consolidated_observation", observationIds: a.parents.map(r => r.id) }
      : { kind: "consolidated_reflection", reflectionIds: a.parents.map(r => r.id) }, metadata: {
      sourceTime: sharedTime(parents.map(r => r.metadata.sourceTime)), eventTime: sharedTime(parents.map(r => r.metadata.eventTime)), importance: a.importance,
      proposedClassification: admission.proposed, admittedClassification: admission.admitted, policyRevision, explanation: null } };
  });
  // This is the only final materialization. The existing proposal/comparison
  // capture owns every bound before the sole native comparison is issued.
  return captureOwnerMaintenanceComparison({ snapshot: request.snapshot, bodies: request.bodies, targetTokens: request.targetTokens,
    proposal: { attempt: input.attempt, snapshot: request.snapshot, batchId, fullyRead: selected.reads.map(r => r.membership), additions,
      changes: draft.changes.map(c => ({ recordId: c.target.id, action: c.action.action === "restore" ? c.action : { ...c.action,
        replacements: c.action.replacements.map(r => r.kind === "existing" ? r.reference.id : ids.get(r.localKey)!) } })) },
    supportBodies: selected.reads.map(r => r.body) });
}
/** Pure conversion followed by the existing pure native operation, exactly once.
 * The caller owns evidence provenance, authority, ID issuance and eventual CAS.
 * No API/schema/wire or public binding is added by this internal helper. */
export async function finalizeOwnerMaintenanceProposal(input: OwnerMaintenanceFinalizationInput,
  binding: Pick<NativeBinding, "compareOwnerMaintenance">) {
  try {
    const captured = prepare(input);
    const raw = await binding.compareOwnerMaintenance(captured.input);
    const compared = validateOwnerMaintenanceComparisonReply(JSON.stringify(raw), captured);
    if (compared.status !== "owner_compared" || !compared.result.noWorse) return refuse();
    return freeze({ proposal: captured.proposal, expectedComparedDigest: captured.proposalDigest, comparison: compared.result });
  } catch { return refuse(); }
}
