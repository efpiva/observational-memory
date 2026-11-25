import { admissionDescriptor, counter, plainData } from "./admission-wire.ts";
import type { AdmissionDescriptor } from "./admission-wire.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";
import type { InstalledOwnerRequest } from "./installed-intake-wire.ts";

export interface AcceptedReceiptMetadata {
  readonly ordinal: string;
  readonly capturedRevision: string;
  readonly committedRevision: string;
  readonly target: AdmissionDescriptor;
}
/** Complete bounded immutable examination prefix. Not an arrival frontier or a body grant. */
export interface AcceptedReceiptSource {
  readonly processingStart: "0";
  readonly scopeCut: string;
  readonly receipts: readonly AcceptedReceiptMetadata[];
}
export interface AcceptedReceiptsRequest extends InstalledOwnerRequest { maxBytes: number }
const invalid = (): never => { throw Error("INVALID_DATA"); };
const revision = (v: unknown, positive = false) => counter(v, "9223372036854775807", positive);
export function acceptedReceiptSource(value: unknown, scope: RuntimeScope): AcceptedReceiptSource {
  const p = plainData(value, ["processingStart", "scopeCut", "receipts"]);
  if (p.processingStart !== "0" || !Array.isArray(p.receipts) || p.receipts.length > 64) return invalid();
  const scopeCut = revision(p.scopeCut), ids = new Set<string>(), captures = new Set<string>();
  let previousCommit = 0n;
  const receipts = p.receipts.map((value, i) => {
    const r = plainData(value, ["ordinal", "capturedRevision", "committedRevision", "target"]);
    const ordinal = revision(r.ordinal, true), capturedRevision = revision(r.capturedRevision, true), committedRevision = revision(r.committedRevision, true);
    const target = admissionDescriptor(r.target, scope as unknown as Record<string, unknown>);
    if (ordinal !== String(i + 1) || BigInt(committedRevision) <= previousCommit || BigInt(committedRevision) <= BigInt(capturedRevision)
      || BigInt(committedRevision) > BigInt(scopeCut) || ids.has(target.advancementId) || captures.has(capturedRevision)
      || Buffer.byteLength(JSON.stringify(target)) > 32768) return invalid();
    previousCommit = BigInt(committedRevision); ids.add(target.advancementId); captures.add(capturedRevision);
    return Object.freeze({ ordinal, capturedRevision, committedRevision, target });
  });
  const out = Object.freeze({ processingStart: "0" as const, scopeCut, receipts: Object.freeze(receipts) });
  if (Buffer.byteLength(JSON.stringify(out)) > 1024 * 1024) return invalid();
  return out;
}
