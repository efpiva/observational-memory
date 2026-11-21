import { id, plainData, scopeKeys } from "./admission-wire.ts";
import { scope as ownScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ProcessingCheckpoint } from "./runtime-store-wire.ts";
import { cursor, digest, revision } from "./stage-store-wire.ts";
import type { StageCursor } from "./stage-store-wire.ts";
export interface InspectionStage { readonly revision: string; readonly cursor: StageCursor; readonly lastRecordCount: number | null }
export interface InspectionMaintenance { readonly id: string; readonly revision: string; readonly triggerDigest: string; readonly outcome: "started" | "failed" | "no_progress" | "completed" }
export interface InspectionSelection {
  readonly head: Readonly<{ selectionId: string; revision: string; digest: string }>;
  readonly checkpoint: Readonly<ProcessingCheckpoint>;
  readonly rendererVersion: "om-memory-jsonl-v1"; readonly estimatorVersion: "utf8-ceil-div4-v1";
  readonly orderingVersion: "source-end-creation-v1"; readonly emittedBytes: number; readonly estimatedTokens: number;
}
export interface Inspection {
  readonly scope: Readonly<RuntimeScope>; readonly revision: string; readonly checkpoint: Readonly<ProcessingCheckpoint>;
  readonly capturedRevision: string; readonly observer: InspectionStage; readonly reflector: InspectionStage;
  readonly activeObservations: number; readonly activeReflections: number;
  readonly observationMaintenance: InspectionMaintenance | null; readonly reflectionMaintenance: InspectionMaintenance | null;
  readonly selected: InspectionSelection | null;
}
const invalid = (): never => { throw new Error("INVALID_DATA"); };
const le = (a: string, b: string) => BigInt(a) <= BigInt(b);
function count(v: unknown, max: number): number {
  if (typeof v !== "number" || !Number.isSafeInteger(v) || v < 0 || v > max) return invalid(); return v;
}
function checkpoint(v: unknown): Readonly<ProcessingCheckpoint> {
  const p = plainData(v, ["start", "current"]), start = revision(p.start), current = revision(p.current);
  if (!le(start, current)) invalid(); return Object.freeze({ start, current });
}
/** Closed, lossless metadata only. Never accepts record bodies or a partial scope. */
export function inspection(v: unknown, expected: RuntimeScope): Inspection {
  const p = plainData(v, ["scope", "revision", "checkpoint", "capturedRevision", "observer", "reflector", "activeObservations", "activeReflections", "observationMaintenance", "reflectionMaintenance", "selected"]);
  const scope = Object.freeze(ownScope(p.scope));
  if (scopeKeys.some(k => scope[k] !== expected[k])) invalid();
  const rev = revision(p.revision), cp = checkpoint(p.checkpoint), capturedRevision = revision(p.capturedRevision);
  if (!le(cp.current, rev) || !le(capturedRevision, rev) || (BigInt(cp.current) > BigInt(cp.start) && !le(cp.current, capturedRevision))) invalid();
  function stage(value: unknown, kind: "observer" | "reflector"): InspectionStage {
    const s = plainData(value, ["revision", "cursor", "lastRecordCount"]), r = revision(s.revision), c = cursor(s.cursor, kind);
    const lastRecordCount = s.lastRecordCount === null ? null : count(s.lastRecordCount, 64);
    if (!le(r, rev) || (r === "0") !== (lastRecordCount === null)) invalid();
    if (c.stage === "observer" && (c.capturedRevision !== cp.current || (r === "0") !== (cp.current === cp.start))) invalid();
    if (c.stage === "reflector" && ((r === "0") !== (c.after === null) || (c.after !== null && !le(c.after.revision, rev)))) invalid();
    return Object.freeze({ revision: r, cursor: c, lastRecordCount });
  }
  function maintenance(value: unknown): InspectionMaintenance | null {
    if (value === null) return null;
    const m = plainData(value, ["id", "revision", "triggerDigest", "outcome"]), r = revision(m.revision, true);
    if (!["started", "failed", "no_progress", "completed"].includes(m.outcome as string) || !le(r, rev)) invalid();
    return Object.freeze({ id: id(m.id), revision: r, triggerDigest: digest(m.triggerDigest), outcome: m.outcome as InspectionMaintenance["outcome"] });
  }
  let selected: InspectionSelection | null = null;
  if (p.selected !== null) {
    const s = plainData(p.selected, ["head", "checkpoint", "rendererVersion", "estimatorVersion", "orderingVersion", "emittedBytes", "estimatedTokens"]);
    const h = plainData(s.head, ["selectionId", "revision", "digest"]), saved = checkpoint(s.checkpoint);
    if (saved.start !== cp.start || !le(saved.current, cp.current) || saved.current === saved.start
      || s.rendererVersion !== "om-memory-jsonl-v1" || s.estimatorVersion !== "utf8-ceil-div4-v1" || s.orderingVersion !== "source-end-creation-v1") invalid();
    const emittedBytes = count(s.emittedBytes, 8 * 1024 * 1024), estimatedTokens = count(s.estimatedTokens, 2 * 1024 * 1024);
    if (!emittedBytes || estimatedTokens !== Math.ceil(emittedBytes / 4)) invalid();
    selected = Object.freeze({ head: Object.freeze({ selectionId: id(h.selectionId), revision: revision(h.revision, true), digest: digest(h.digest) }),
      checkpoint: saved, rendererVersion: "om-memory-jsonl-v1", estimatorVersion: "utf8-ceil-div4-v1", orderingVersion: "source-end-creation-v1", emittedBytes, estimatedTokens });
  }
  const result = Object.freeze({ scope, revision: rev, checkpoint: cp, capturedRevision, observer: stage(p.observer, "observer"), reflector: stage(p.reflector, "reflector"),
    activeObservations: count(p.activeObservations, 4096), activeReflections: count(p.activeReflections, 4096),
    observationMaintenance: maintenance(p.observationMaintenance), reflectionMaintenance: maintenance(p.reflectionMaintenance), selected });
  if (result.activeObservations + result.activeReflections > 4096 || Buffer.byteLength(JSON.stringify(result)) > 64 * 1024) invalid();
  return result;
}
