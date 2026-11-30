// Protected owner maintenance index transport, not policy or search availability.
import { plainData } from "./admission-wire.ts";
import { invalid, same } from "./recording-wire.ts";
import { memoryOwnerBinding } from "./installed-intake-wire.ts";
import type { InstalledOwnerRequest, MemoryOwnerBinding } from "./installed-intake-wire.ts";
import { ownerHeader, coreOwnerHeader, coreOwner } from "./installed-stage-wire.ts";
import type { OwnerRecordHeader } from "./installed-stage-wire.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
import { captureIndexCommand, validateIndexReply, vectorRequestFields } from "./vector-index-wire.ts";
import type { RecordHeaderPage, VectorSpace, VectorInput, VectorMetadataPage, VectorPutOutcome, VectorRanking, VectorOperation } from "./vector-index-wire.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";

export interface OwnerRecordHeadersRequest extends InstalledOwnerRequest { after: OwnerRecordHeader | null; upperRevision: string | null; limit: number; maxBytes: number }
export interface OwnerVectorMetadataRequest extends InstalledOwnerRequest { space: VectorSpace; candidateHeaders: readonly OwnerRecordHeader[]; upperRevision: string; maxBytes: number }
export type OwnerVectorInput = VectorInput<OwnerRecordHeader>;
export interface PutOwnerVectorsRequest extends InstalledOwnerRequest { space: VectorSpace; items: readonly OwnerVectorInput[] }
export interface RankOwnerVectorsRequest extends OwnerVectorMetadataRequest { queryValues: readonly number[]; limit: number }
export interface OwnerRecordHeaderPage extends RecordHeaderPage<OwnerRecordHeader> { readonly binding: MemoryOwnerBinding }
export interface OwnerVectorMetadataPage extends VectorMetadataPage { readonly binding: MemoryOwnerBinding }
export interface OwnerVectorPutOutcome extends VectorPutOutcome { readonly binding: MemoryOwnerBinding }
export interface OwnerVectorRanking extends VectorRanking<OwnerRecordHeader> { readonly binding: MemoryOwnerBinding }
const operations = {
  read_owner_record_headers: "read_record_headers",
  read_owner_vector_metadata: "read_vector_metadata",
  put_owner_vectors: "put_vectors",
  rank_owner_vectors: "rank_vectors",
} as const;
export const OWNER_VECTOR_OPERATIONS = Object.freeze(Object.keys(operations) as OwnerVectorOperation[]);
export type OwnerVectorOperation = keyof typeof operations;
export type OwnerVectorReply = OwnerRecordHeaderPage | OwnerVectorMetadataPage | OwnerVectorPutOutcome | OwnerVectorRanking;
type Data = Record<string, unknown>;
const INPUT = 8 * 1024 * 1024;
function bytes(v: unknown): number { return Buffer.byteLength(JSON.stringify(v)); }
// Incremental charging prevents a bounded array of individually large lineage
// headers from allocating the whole expanded candidate set before refusal.
function decoder(expected: MemoryOwnerBinding, max: number): (v: unknown) => OwnerRecordHeader {
  let used = bytes(expected);
  return v => {
    const h = ownerHeader(v, expected.owner);
    used += Math.max(bytes(h), Buffer.byteLength(historicalCoreJson(coreOwnerHeader(h)))) + 1;
    if (BigInt(h.birthWindow) > BigInt(expected.activeWindow) || used > max) invalid();
    return h;
  };
}
// Measure the core tuple's structure too: snake-case fields and terminal lineage
// must not borrow a smaller wire-header estimate. Floating components are charged
// separately with conservative fixed headroom, never reserialized as Rust f64.
function coreInput(c: Data, op: VectorOperation): unknown {
  const b = c.expected as MemoryOwnerBinding, binding = { owner: coreOwner(b.owner), active_window: numeric(b.activeWindow) };
  if (op === "read_record_headers") return [binding, c.after === null ? null : coreOwnerHeader(c.after as OwnerRecordHeader), c.upperRevision === null ? null : numeric(c.upperRevision as string), c.limit, c.maxBytes];
  const s = c.space as VectorSpace, space = { format_version: s.formatVersion, protocol: s.protocol, provider: s.provider, model: s.model, profile_version: s.profileVersion, dimensions: s.dimensions, endpoint_digest: s.endpointDigest, text_recipe: s.textRecipe };
  if (op === "put_vectors") return [binding, space, (c.items as readonly OwnerVectorInput[]).map(i => ({ header: coreOwnerHeader(i.header), input_digest: i.inputDigest, values: [] }))];
  const headers = (c.candidateHeaders as readonly OwnerRecordHeader[]).map(coreOwnerHeader), cut = numeric(c.upperRevision as string);
  return op === "rank_vectors" ? [binding, space, [], headers, cut, c.limit, c.maxBytes] : [binding, space, headers, cut, c.maxBytes];
}
export function ownerVectorRequestFields(op: OwnerVectorOperation): readonly string[] {
  return ["expected", ...vectorRequestFields(operations[op])];
}
export function captureOwnerVectorCommand(op: OwnerVectorOperation, input: Data, scope: RuntimeScope): Data {
  const expected = memoryOwnerBinding(input.expected, scope), legacy = operations[op];
  // Only the first header lookup may select the current cut. Metadata/ranking
  // never turn null into a fresh cut or a successful empty search.
  if ((legacy === "read_vector_metadata" || legacy === "rank_vectors") && input.upperRevision === null) invalid();
  const payload = captureIndexCommand(legacy, input, decoder(expected, INPUT));
  const command = { expected, ...payload };
  // Decimal strings conservatively count at least their numeric structural size.
  // Reserve 32 bytes per f64 rather than emulating Rust's float serialization.
  const components = legacy === "put_vectors"
    ? (payload.items as readonly OwnerVectorInput[]).reduce((n, i) => n + i.values.length, 0)
    : legacy === "rank_vectors" ? (payload.queryValues as readonly number[]).length : 0;
  if (Math.max(bytes(command), Buffer.byteLength(historicalCoreJson(coreInput(command, legacy)))) + components * 32 > INPUT) invalid();
  return command;
}
export function validateOwnerVectorReply(op: OwnerVectorOperation, input: unknown, c: Data, scope: RuntimeScope): OwnerVectorReply {
  const legacy = operations[op], expected = c.expected as MemoryOwnerBinding;
  const fields = legacy === "read_record_headers" ? ["upperRevision", "headers", "hasMore"]
    : legacy === "read_vector_metadata" ? ["upperRevision", "entries"]
    : legacy === "put_vectors" ? ["revision", "inserted", "existing"] : ["upperRevision", "hits", "missingIds"];
  const r = plainData(input, ["binding", ...fields]), binding = memoryOwnerBinding(r.binding, scope);
  if (!same(binding, expected)) invalid();
  if (legacy !== "put_vectors" && bytes(r) > (c.maxBytes as number)) invalid();
  const { binding: _, ...payload } = r;
  const result = validateIndexReply(legacy, payload, c, decoder(binding, legacy === "put_vectors" ? INPUT : c.maxBytes as number));
  return Object.freeze({ binding, ...result });
}
