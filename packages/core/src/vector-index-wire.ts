import { counter, id, plainData } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { recordHeader } from "./exact-record-wire.ts";
import type { RecordHeader } from "./exact-record-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";

/** Host-neutral identity only. No endpoint inference, permission or readiness. */
export interface VectorSpace {
  readonly formatVersion: 1; readonly protocol: "openai-compatible";
  readonly provider: string; readonly model: string; readonly profileVersion: string;
  readonly dimensions: number; readonly endpointDigest: string;
  readonly textRecipe: "raw-text-json-string-v1";
}
export interface RecordHeadersRequest extends ScopedStoreRequest { after: RecordHeader | null; upperRevision: string | null; limit: number; maxBytes: number }
export interface RecordHeaderPage<H = RecordHeader> { readonly upperRevision: string; readonly headers: readonly H[]; readonly hasMore: boolean }
export interface VectorMetadataRequest extends ScopedStoreRequest { space: VectorSpace; candidateHeaders: readonly RecordHeader[]; upperRevision: string | null; maxBytes: number }
export interface VectorMetadata { readonly payloadDigest: string; readonly inputDigest: string; readonly byteDigest: string; readonly createdRevision: string }
export interface VectorMetadataPage { readonly upperRevision: string; readonly entries: readonly { readonly recordId: string; readonly metadata: VectorMetadata | null }[] }
export interface VectorInput<H = RecordHeader> { readonly header: H; readonly inputDigest: string; readonly values: readonly number[] }
export interface PutVectorsRequest extends ScopedStoreRequest { space: VectorSpace; items: readonly VectorInput[] }
export interface VectorPutOutcome { readonly revision: string; readonly inserted: number; readonly existing: number }
export interface RankVectorsRequest extends ScopedStoreRequest { space: VectorSpace; queryValues: readonly number[]; candidateHeaders: readonly RecordHeader[]; upperRevision: string; limit: number; maxBytes: number }
export interface RankedVector<H = RecordHeader> { readonly header: H; readonly score: number }
export interface VectorRanking<H = RecordHeader> { readonly upperRevision: string; readonly hits: readonly RankedVector<H>[]; readonly missingIds: readonly string[] }
export const VECTOR_OPERATIONS = ["read_record_headers", "read_vector_metadata", "put_vectors", "rank_vectors"] as const;
export type VectorOperation = typeof VECTOR_OPERATIONS[number];
export type IndexReply<H> = RecordHeaderPage<H> | VectorMetadataPage | VectorPutOutcome | VectorRanking<H>;
export type VectorReply = IndexReply<RecordHeader>;
/** Shared immutable vector coordinates, not source or owner authority. */
export type IndexHeader = Pick<RecordHeader, "id" | "createdRevision" | "appendOrdinal" | "payloadDigest">;
type Data = Record<string, unknown>;
const I64 = "9223372036854775807", INPUT_BYTES = 8 * 1024 * 1024, OUTPUT_BYTES = 2 * 1024 * 1024;
function revision(v: unknown): string { return counter(v, I64); }
function bounded(v: unknown, maximum: number, minimum = 1): number {
  if (typeof v !== "number" || !Number.isSafeInteger(v) || v < minimum || v > maximum) invalid();
  return v;
}
function digest(v: unknown, domain: string): string {
  if (typeof v !== "string" || !new RegExp(`^${domain}-sha256:[a-f0-9]{64}$`).test(v)) invalid();
  return v;
}
function bytes(v: unknown): number { return Buffer.byteLength(JSON.stringify(v)); }
function same(a: unknown, b: unknown): boolean { return JSON.stringify(a) === JSON.stringify(b); }
function compare(a: string, b: string): number { return BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0; }
function coordinate(a: IndexHeader, b: IndexHeader): number { return compare(a.createdRevision, b.createdRevision) || compare(a.appendOrdinal, b.appendOrdinal); }
function order(a: IndexHeader, b: IndexHeader): number { return coordinate(a, b) || Buffer.compare(Buffer.from(a.id), Buffer.from(b.id)); }
function atCut(h: IndexHeader, cut: string): void { if (compare(h.createdRevision, cut) > 0) invalid(); }
function space(input: unknown): VectorSpace {
  const s = plainData(input, ["formatVersion", "protocol", "provider", "model", "profileVersion", "dimensions", "endpointDigest", "textRecipe"]);
  if (s.formatVersion !== 1 || s.protocol !== "openai-compatible" || s.textRecipe !== "raw-text-json-string-v1") invalid();
  const owned = Object.freeze({ formatVersion: 1 as const, protocol: s.protocol, provider: id(s.provider), model: id(s.model), profileVersion: id(s.profileVersion), dimensions: bounded(s.dimensions, 4096), endpointDigest: digest(s.endpointDigest, "om-embedding-endpoint-v1"), textRecipe: s.textRecipe });
  if (bytes(owned) > 16 * 1024) invalid();
  return owned;
}
function values(input: unknown, dimensions: number): readonly number[] {
  const v = array(input, 4096);
  if (v.length !== dimensions || !v.every(n => typeof n === "number" && Number.isFinite(n)) || !v.some(n => n !== 0)) invalid();
  return Object.freeze(v as number[]);
}
function headers<H extends IndexHeader>(input: unknown, header: (v: unknown) => H): readonly H[] {
  const h = array(input, 128).map(header);
  if (h.length === 0 || new Set(h.map(h => h.id)).size !== h.length) invalid();
  return Object.freeze(h);
}
export function vectorRequestFields(operation: VectorOperation): string[] {
  switch (operation) {
    case "read_record_headers": return ["after", "upperRevision", "limit", "maxBytes"];
    case "read_vector_metadata": return ["space", "candidateHeaders", "upperRevision", "maxBytes"];
    case "put_vectors": return ["space", "items"];
    case "rank_vectors": return ["space", "queryValues", "candidateHeaders", "upperRevision", "limit", "maxBytes"];
  }
}
export function captureVectorCommand(operation: VectorOperation, input: Data, scope: RuntimeScope): Data {
  return captureIndexCommand(operation, input, v => recordHeader(v, scope));
}
export function captureIndexCommand<H extends IndexHeader>(operation: VectorOperation, input: Data, header: (v: unknown) => H): Data {
  if (operation === "read_record_headers") {
    const after = input.after === null ? null : header(input.after);
    const upperRevision = input.upperRevision === null ? null : revision(input.upperRevision);
    if (after !== null) { if (upperRevision === null) invalid(); atCut(after, upperRevision); }
    return { after, upperRevision, limit: bounded(input.limit, 64), maxBytes: bounded(input.maxBytes, OUTPUT_BYTES) };
  }
  const s = space(input.space);
  let command: Data;
  if (operation === "put_vectors") {
    const items = array(input.items, 16).map(item => {
      const i = plainData(item, ["header", "inputDigest", "values"]);
      return Object.freeze({ header: header(i.header), inputDigest: digest(i.inputDigest, "om-embedding-input-v1"), values: values(i.values, s.dimensions) });
    });
    if (items.length === 0 || new Set(items.map(i => i.header.id)).size !== items.length) invalid();
    command = { space: s, items: Object.freeze(items) };
  } else {
    const h = headers(input.candidateHeaders, header);
    const upperRevision = input.upperRevision === null && operation === "read_vector_metadata" ? null : revision(input.upperRevision);
    if (upperRevision !== null) for (const header of h) atCut(header, upperRevision);
    command = { space: s, candidateHeaders: h, upperRevision, maxBytes: bounded(input.maxBytes, OUTPUT_BYTES) };
    if (operation === "rank_vectors") {
      command.queryValues = values(input.queryValues, s.dimensions);
      command.limit = bounded(input.limit, 32);
    }
  }
  // Bound our owned encoding. Rust independently bounds its exact serde input
  // and work; JS does not emulate serde f64 spellings or cosine arithmetic.
  if (bytes(command) > INPUT_BYTES) invalid();
  return command;
}
export function validateVectorReply(operation: VectorOperation, input: unknown, c: Data, scope: RuntimeScope): VectorReply {
  return validateIndexReply(operation, input, c, v => recordHeader(v, scope));
}
export function validateIndexReply<H extends IndexHeader>(operation: VectorOperation, input: unknown, c: Data, decodeHeader: (v: unknown) => H): IndexReply<H> {
  if (operation !== "put_vectors" && bytes(input) > (c.maxBytes as number)) invalid();
  if (operation === "put_vectors") {
    const r = plainData(input, ["revision", "inserted", "existing"]), rev = revision(r.revision);
    const items = c.items as readonly VectorInput<H>[];
    const inserted = bounded(r.inserted, items.length, 0), existing = bounded(r.existing, items.length, 0);
    if (inserted + existing !== items.length || items.some(i => compare(rev, i.header.createdRevision) <= 0)) invalid();
    return Object.freeze({ revision: rev, inserted, existing });
  }
  if (operation === "read_record_headers") {
    const r = plainData(input, ["upperRevision", "headers", "hasMore"]), upperRevision = revision(r.upperRevision);
    if ((c.upperRevision !== null && upperRevision !== c.upperRevision) || typeof r.hasMore !== "boolean") invalid();
    const h = array(r.headers, c.limit as number).map(decodeHeader);
    const ids = new Set<string>(); let previous = c.after as H | null;
    if (previous !== null) { atCut(previous, upperRevision); ids.add(previous.id); }
    for (const header of h) {
      atCut(header, upperRevision);
      if (ids.has(header.id) || (previous !== null && coordinate(header, previous) <= 0)) invalid();
      ids.add(header.id); previous = header;
    }
    if (r.hasMore && (h.length === 0 || h.length !== c.limit)) invalid();
    return Object.freeze({ upperRevision, headers: Object.freeze(h), hasMore: r.hasMore });
  }
  const h = c.candidateHeaders as readonly H[];
  if (operation === "read_vector_metadata") {
    const r = plainData(input, ["upperRevision", "entries"]), upperRevision = revision(r.upperRevision);
    if (c.upperRevision !== null && upperRevision !== c.upperRevision) invalid();
    for (const header of h) atCut(header, upperRevision);
    const entries = array(r.entries, 128).map((entry, i) => {
      const e = plainData(entry, ["recordId", "metadata"]), header = h[i];
      if (header === undefined || e.recordId !== header.id) invalid();
      let metadata: VectorMetadata | null = null;
      if (e.metadata !== null) {
        const m = plainData(e.metadata, ["payloadDigest", "inputDigest", "byteDigest", "createdRevision"]);
        const createdRevision = revision(m.createdRevision);
        if (m.payloadDigest !== header.payloadDigest || compare(createdRevision, header.createdRevision) <= 0 || compare(createdRevision, upperRevision) > 0) invalid();
        metadata = Object.freeze({ payloadDigest: header.payloadDigest, inputDigest: digest(m.inputDigest, "om-embedding-input-v1"), byteDigest: digest(m.byteDigest, "om-vector-bytes-v1"), createdRevision });
      }
      return Object.freeze({ recordId: header.id, metadata });
    });
    if (entries.length !== h.length) invalid();
    return Object.freeze({ upperRevision, entries: Object.freeze(entries) });
  }
  const r = plainData(input, ["upperRevision", "hits", "missingIds"]), upperRevision = revision(r.upperRevision);
  if (upperRevision !== c.upperRevision) invalid();
  const candidates = new Map(h.map(header => [header.id, header]));
  const missingIds = array(r.missingIds, 128).map(id), missing = new Set(missingIds);
  if (missing.size !== missingIds.length || !same(h.filter(h => missing.has(h.id)).map(h => h.id), missingIds)) invalid();
  const seen = new Set<string>(); let previous: RankedVector<H> | undefined;
  const hits = array(r.hits, c.limit as number).map(hit => {
    const v = plainData(hit, ["header", "score"]), header = decodeHeader(v.header);
    if (!same(header, candidates.get(header.id)) || seen.has(header.id) || missing.has(header.id) || typeof v.score !== "number" || !Number.isFinite(v.score) || v.score < -1 || v.score > 1) invalid();
    atCut(header, upperRevision);
    if (previous && (v.score > previous.score || (v.score === previous.score && order(previous.header, header) >= 0))) invalid();
    seen.add(header.id); const result = Object.freeze({ header, score: v.score }); previous = result; return result;
  });
  if (hits.length !== Math.min(c.limit as number, h.length - missing.size)) invalid();
  return Object.freeze({ upperRevision, hits: Object.freeze(hits), missingIds: Object.freeze(missingIds) });
}
