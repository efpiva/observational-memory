// Invocation-local owner citations. These bindings are not authorization receipts.
import { isDeepStrictEqual } from "node:util";
import { counter, id, plainData, text } from "./admission-wire.ts";
import { array, boundedString, classification, invalid, recorderFailure, RECORDING_BYTES, terminal, validateRecorderReply, validateRecordingError } from "./recording-wire.ts";
import type { DraftFields, PreflightResult, RecorderFailure, RecorderTerminal, SubmitResult } from "./recording-wire.ts";
import { memoryOwnerBinding } from "./installed-intake-wire.ts";
import type { MemoryOwnerBinding } from "./installed-intake-wire.ts";
import { digest } from "./stage-store-wire.ts";

export interface OwnerReflectorBinding {
  readonly version: 1; readonly owner: MemoryOwnerBinding; readonly pageDigest: string; readonly observationIds: readonly string[];
}
export interface OwnerReflectorDraft extends DraftFields {
  readonly observations: readonly { readonly index: string; readonly id: string; readonly recordKind: "observation" }[];
}
type Bound = { readonly wireVersion: 3; readonly stage: "installed_reflector"; readonly binding: OwnerReflectorBinding };
export type OwnerReflectorFinishResult = RecorderFailure | Readonly<Bound & (
  { status: "draft"; records: readonly OwnerReflectorDraft[] } |
  { status: "no_submission" | "rejected" | "incomplete" | "cannot_fit" } |
  { status: "withheld"; reason: Exclude<RecorderTerminal,"clean"> })>;
export interface OwnerReflectorRecorder {
  preflight(ids: readonly string[]): Promise<PreflightResult>;
  submit(modelJson: string): Promise<SubmitResult>;
  finish(ending: RecorderTerminal): Promise<OwnerReflectorFinishResult>;
  abandon(): void;
}
export function canonicalReply(input: unknown, limit: number): unknown {
  const encoded = text(input,limit,false);
  const parsed: unknown = JSON.parse(encoded, (_k,v: unknown) => {
    if (typeof v === "number" && !Number.isSafeInteger(v)) invalid();
    return v;
  });
  // Refuses duplicate keys and noncanonical/lossy transport, including unsafe integers.
  if (JSON.stringify(parsed) !== encoded) invalid();
  return parsed;
}
export function ownerReflectorBinding(input: unknown, expected: OwnerReflectorBinding): OwnerReflectorBinding {
  const b = plainData(input,["version","owner","pageDigest","observationIds"]);
  if (b.version !== 1) invalid();
  const owner = memoryOwnerBinding(b.owner,expected.owner.owner), pageDigest = digest(b.pageDigest);
  const observationIds = Object.freeze(array(b.observationIds,64).map(id));
  if (!observationIds.length || new Set(observationIds).size !== observationIds.length) invalid();
  const captured: OwnerReflectorBinding = Object.freeze({version:1,owner,pageDigest,observationIds});
  if (!isDeepStrictEqual(captured,expected)) invalid();
  return captured;
}
export function validateOwnerRecorderReply(input: unknown, operation: "preflight" | "submit" | "finish", captured: OwnerReflectorBinding, ending?: RecorderTerminal): PreflightResult | SubmitResult | OwnerReflectorFinishResult {
  if (operation !== "finish") {
    canonicalReply(input,RECORDING_BYTES);
    return validateRecorderReply(input,operation);
  }
  const parsed = canonicalReply(boundedString(input),512*1024);
  const r = plainData(parsed,["wireVersion","status","stage","binding","records","reason","code","index"],["stage","binding","records","reason","code","index"]);
  if (r.status === "error") return validateRecordingError(parsed,["TOO_LARGE","BUSY","CLOSED","NATIVE_FAILURE"]);
  if (r.wireVersion !== 3 || r.stage !== "installed_reflector") invalid();
  const binding = ownerReflectorBinding(r.binding,captured);
  const base: Bound = {wireVersion:3,stage:"installed_reflector",binding};
  if (r.status === "withheld") {
    plainData(parsed,["wireVersion","status","stage","binding","reason"]);
    const reason = terminal(r.reason); if (reason === "clean" || reason !== ending) invalid();
    return Object.freeze({...base,status:"withheld",reason});
  }
  if (ending !== "clean") invalid();
  if (r.status !== "draft") {
    plainData(parsed,["wireVersion","status","stage","binding"]);
    if (r.status !== "no_submission" && r.status !== "rejected" && r.status !== "incomplete" && r.status !== "cannot_fit") invalid();
    return Object.freeze({...base,status:r.status});
  }
  plainData(parsed,["wireVersion","status","stage","binding","records"]);
  let bytes = 0, expandedBytes = Buffer.byteLength(JSON.stringify({...base,status:"draft",records:[]}));
  const records: OwnerReflectorDraft[] = [];
  for (const value of array(r.records,64)) {
    const d = plainData(value,["text","importance","proposedClassification","observationIndices"]);
    const draftText = text(d.text,65536); bytes += Buffer.byteLength(draftText);
    if (bytes > 65536 || !["critical","high","medium","low"].includes(d.importance as string)) invalid();
    const indices = array(d.observationIndices,128).map(v => counter(v,"63"));
    if (!indices.length || new Set(indices).size !== indices.length) invalid();
    const observations = Object.freeze(indices.map(index => {
      const id = binding.observationIds[Number(index)]; if (id === undefined) invalid();
      return Object.freeze({index,id,recordKind:"observation" as const});
    }));
    const record = Object.freeze({text:draftText,importance:d.importance as DraftFields["importance"],proposedClassification:classification(d.proposedClassification),observations});
    expandedBytes += Buffer.byteLength(JSON.stringify(record)) + Number(records.length > 0);
    if (expandedBytes > RECORDING_BYTES) return recorderFailure("TOO_LARGE");
    records.push(record);
  }
  return Object.freeze({...base,status:"draft",records:Object.freeze(records)});
}
