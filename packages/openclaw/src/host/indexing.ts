import { createHash } from "node:crypto";
import { counter, plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { OmConfig } from "../config.ts";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { EMBEDDING_LIMITS } from "../policy/embedding-binding.ts";
import { recordHeader } from "@efpiva/observational-memory/exact-record-wire";
import type { RecordHeader, RuntimeScope, VectorSpace, RankedVector, VectorInput } from "@efpiva/observational-memory/runtime-store";
import { embeddingConfiguration, assertEmbeddingCorrespondence } from "./embeddings.ts";
import type { EmbeddingResult, EmbeddingUnavailableCode, PreparedEmbedding } from "./embeddings.ts";

export const INDEX_BYTES = 2 * 1024 * 1024;
export type IndexUnavailable = { readonly status: "unavailable"; readonly code: EmbeddingUnavailableCode | "commit_unconfirmed" };
export type IndexPageRequest = { readonly after: RecordHeader | null; readonly upperRevision: string | null; readonly signal?: AbortSignal };
export type HeaderSearchRequest = { readonly text: string; readonly limit: number; readonly maxRecords: number; readonly upperRevision?: string; readonly signal?: AbortSignal };
export type IndexPageResult = IndexUnavailable | {
  readonly status: "ok"; readonly coverage: "page_metadata_only"; readonly upperRevision: string; readonly after: RecordHeader | null;
  readonly hasMore: boolean; readonly space: VectorSpace;
  readonly examined: number; readonly present: number; readonly inserted: number; readonly existing: number;
};
export type HeaderSearchResult = IndexUnavailable | {
  readonly status: "ok"; readonly availability: "complete" | "partial";
  readonly partialReasons: readonly ("missing_vectors" | "scan_limit")[];
  readonly hits: readonly RankedVector[]; readonly space: VectorSpace; readonly upperRevision: string;
  readonly examined: number; readonly missing: number; readonly hasMore: boolean;
};
const invalid = (): never => { throw new Error("OM_INDEX_INVALID"); };
function signal(value: unknown): AbortSignal | undefined {
  if (value !== undefined && !(value instanceof AbortSignal)) invalid();
  return value as AbortSignal | undefined;
}
export function ownIndexPage(input: IndexPageRequest, scope: RuntimeScope): IndexPageRequest {
  const r = plainData(input, ["after", "upperRevision", "signal"], ["signal"]);
  const after = r.after === null ? null : recordHeader(r.after, scope);
  const upperRevision = r.upperRevision === null ? null : counter(r.upperRevision, "9223372036854775807");
  if (after && (upperRevision === null || BigInt(after.createdRevision) > BigInt(upperRevision))) invalid();
  return Object.freeze({ after, upperRevision, signal: signal(r.signal) });
}
export function ownHeaderSearch(input: HeaderSearchRequest): HeaderSearchRequest {
  const r = plainData(input, ["text", "limit", "maxRecords", "upperRevision", "signal"], ["upperRevision", "signal"]);
  if (!Number.isSafeInteger(r.limit) || (r.limit as number) < 1 || (r.limit as number) > 32
    || !Number.isSafeInteger(r.maxRecords) || (r.maxRecords as number) < 1 || (r.maxRecords as number) > 4096) invalid();
  return Object.freeze({ text: text(r.text, EMBEDDING_LIMITS.queryBytes, false), limit: r.limit as number, maxRecords: r.maxRecords as number, ...(r.upperRevision === undefined ? {} : { upperRevision: counter(r.upperRevision, "9223372036854775807") }), signal: signal(r.signal) });
}
export function indexSpace(config: NonNullable<OmConfig["embeddings"]>): VectorSpace {
  const { profile, url } = embeddingConfiguration(config);
  return boundSpace(profile, url);
}
function boundSpace(profile: ReturnType<typeof embeddingConfiguration>["profile"], url: string): VectorSpace {
  return Object.freeze({ formatVersion: 1, protocol: profile.protocol, provider: profile.provider, model: profile.model,
    profileVersion: profile.profileVersion, dimensions: profile.dimensions, textRecipe: "raw-text-json-string-v1",
    endpointDigest: `om-embedding-endpoint-v1-sha256:${createHash("sha256").update("om-embedding-endpoint-v1\0").update(url).digest("hex")}` });
}
export interface IndexDocument { readonly header: RecordHeader; readonly manifest: InputManifest[number]; readonly text: string }
/** No fragmentation. An otherwise valid page can require several sequential HTTP calls. */
export function documentBatches(documents: readonly IndexDocument[]): readonly (readonly IndexDocument[])[] {
  const batches: IndexDocument[][] = []; let batch: IndexDocument[] = [], bytes = 0;
  for (const document of documents) {
    const size = Buffer.byteLength(document.text);
    if (size > EMBEDDING_LIMITS.documentBytes) invalid();
    if (batch.length && (batch.length === EMBEDDING_LIMITS.documents || bytes + size > EMBEDDING_LIMITS.documentBytes)) {
      batches.push(batch); batch = []; bytes = 0;
    }
    batch.push(document); bytes += size;
  }
  if (batch.length) batches.push(batch);
  return Object.freeze(batches.map(batch => Object.freeze(batch)));
}
/** Retain and compare the actual successful response, never accept asserted vectors as a grant. */
export function verifyIndexEmbedding(prepared: PreparedEmbedding, result: EmbeddingResult, space: VectorSpace): asserts result is Extract<EmbeddingResult, { status: "ok" }> {
  if (result.status !== "ok") return invalid();
  assertEmbeddingCorrespondence(prepared, prepared.request);
  assertEmbeddingCorrespondence(prepared, { action: "embedding_request", manifest: result.manifest, embedding: result.embedding });
  const p = result.embedding.profile;
  const expected = boundSpace(p, result.embedding.destination.url);
  if (JSON.stringify(expected) !== JSON.stringify(space) || result.vectors.length !== result.embedding.inputs.length) invalid();
  for (const [i, vector] of result.vectors.entries()) {
    const input = result.embedding.inputs[i];
    if (vector.id !== input.id || vector.kind !== input.kind || vector.values.length !== p.dimensions) invalid();
  }
}
export function indexItems(documents: readonly IndexDocument[], prepared: PreparedEmbedding, result: EmbeddingResult, space: VectorSpace): readonly VectorInput[] {
  verifyIndexEmbedding(prepared, result, space);
  if (prepared.request.embedding.purpose !== "documents" || documents.length !== result.manifest.length) invalid();
  return Object.freeze(documents.map((document, i) => {
    if (JSON.stringify(document.manifest) !== JSON.stringify(result.manifest[i])) invalid();
    return Object.freeze({ header: document.header, inputDigest: result.embedding.inputs[i].serializedDigest, values: result.vectors[i].values });
  }));
}
