// Pure strict-facade tests. Callback replies are not a native persistence witness.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { captureRuntimeRequest } from "./runtime-store-wire.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
import { coreOwnerHeader } from "./installed-stage-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import type { OwnerRecordHeader, VectorSpace } from "./runtime-store.ts";
const maxBytes = 2097152, cut = "9007199254740995";
const space: VectorSpace = { formatVersion: 1, protocol: "openai-compatible", provider: "synthetic", model: "test", profileVersion: "test", dimensions: 2, endpointDigest: `om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`, textRecipe: "raw-text-json-string-v1" };
const inputDigest = `om-embedding-input-v1-sha256:${"b".repeat(64)}`;
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
function fixture() {
  const f = ownerComparisonFixture(), headers = f.bodies.map(b => b.header), expected = { owner: f.snapshot.owner, activeWindow: "1" };
  const scoped = { databasePath: "/synthetic/not-opened.sqlite", scope: { ...expected.owner, nativeGeneration: "capture-generation" } }, owned = { ...scoped, expected };
  const reply = (operation: string, result: unknown) => JSON.stringify({ wireVersion: 3, status: "ok", operation, scope: scoped.scope, result });
  const metadata = { payloadDigest: headers[0].payloadDigest, inputDigest, byteDigest: `om-vector-bytes-v1-sha256:${"c".repeat(64)}`, createdRevision: "9007199254740994" };
  return { headers, expected, scoped, owned, reply, metadata };
}
function resign(h: OwnerRecordHeader): OwnerRecordHeader {
  const unsigned = coreOwnerHeader(h); unsigned.integrity_digest = "";
  return { ...h, integrityDigest: createHash("sha256").update("om-owner-record-integrity-v1\0").update(historicalCoreJson(unsigned)).digest("hex") };
}

test("owner vectors: all four successes bind exact source, owner and window including empty/count-only results", async () => {
  const f = fixture(), [a, b] = f.headers;
  const cases = [
    ["readOwnerRecordHeaders", "read_owner_record_headers", { ...f.owned, after: null, upperRevision: null, limit: 1, maxBytes }, { binding: f.expected, upperRevision: "0", headers: [], hasMore: false }],
    ["readOwnerVectorMetadata", "read_owner_vector_metadata", { ...f.owned, space, candidateHeaders: [a], upperRevision: cut, maxBytes }, { binding: f.expected, upperRevision: cut, entries: [{ recordId: a.id, metadata: null }] }],
    ["putOwnerVectors", "put_owner_vectors", { ...f.owned, space, items: [{ header: a, inputDigest, values: [1, 0] }] }, { binding: f.expected, revision: cut, inserted: 1, existing: 0 }],
    ["rankOwnerVectors", "rank_owner_vectors", { ...f.owned, space, candidateHeaders: [a, b], queryValues: [1, 0], upperRevision: cut, limit: 2, maxBytes }, { binding: f.expected, upperRevision: cut, hits: [], missingIds: [a.id, b.id] }],
  ] as const;
  for (const [method, op, request, result] of cases) {
    const invoke = (encoded: string) => (createRuntimeStore(() => encoded)[method] as (input: unknown) => Promise<unknown>)(request);
    const valid = f.reply(op, result);
    assert.equal((await invoke(valid) as { status: string }).status, "ok", op);
    for (const mutate of [(r: any) => { r.result.binding.activeWindow = "2"; }, (r: any) => { r.result.binding.owner.lineageId = "foreign"; }, (r: any) => { r.result.binding.owner.nativeGeneration = null; }, (r: any) => { delete r.result.binding; }, (r: any) => { r.scope.nativeGeneration = null; }, (r: any) => { r.operation = "read_record_headers"; }, (r: any) => { r.result.extra = true; }, (r: any) => { r.result = null; }]) {
      const r = JSON.parse(valid); mutate(r); assert.deepEqual(await invoke(JSON.stringify(r)), error("INVALID_REPLY"), op);
    }
    for (const raw of [valid.replace('"wireVersion":3', '"wireVersion":3,"wireVersion":3'), valid.replace('"activeWindow":"1"', '"activeWindow":"2","activeWin\\u0064ow":"1"'), valid.replace('"result":', '"result":null,"result":')]) assert.deepEqual(await invoke(raw), error("INVALID_REPLY"), op);
  }
});

test("owner vectors: exact cuts, complete headers, order, digests and candidate partition are strict", async () => {
  const f = fixture(), [a, b] = f.headers;
  const request = { ...f.owned, space, candidateHeaders: [a, b], queryValues: [1, 0], upperRevision: cut, limit: 2, maxBytes };
  const result = { binding: f.expected, upperRevision: cut, hits: [{ header: a, score: 0.5 }, { header: b, score: 0.5 }], missingIds: [] };
  const valid = f.reply("rank_owner_vectors", result);
  assert.equal((await createRuntimeStore(() => valid).rankOwnerVectors(request)).status, "ok", "fractional scores are not decimal counters");
  for (const mutate of [(r: any) => { r.upperRevision = null; }, (r: any) => { r.upperRevision = "0"; }, (r: any) => { r.hits.reverse(); }, (r: any) => { r.hits[0].header.integrityDigest = "0".repeat(64); }, (r: any) => { r.hits[0].header = resign({ ...a, payloadDigest: `om-record-payload-v1-sha256:${"f".repeat(64)}` }); }, (r: any) => { r.hits[0].header = resign({ ...a, id: "outside-candidates" }); }, (r: any) => { r.missingIds.push(a.id); }, (r: any) => { r.hits.pop(); }, (r: any) => { r.hits[0].values = [1, 0]; }]) {
    const r = structuredClone(result); mutate(r);
    assert.deepEqual(await createRuntimeStore(() => f.reply("rank_owner_vectors", r)).rankOwnerVectors(request), error("INVALID_REPLY"));
  }
  const metadataRequest = { ...f.owned, space, candidateHeaders: [a, b], upperRevision: cut, maxBytes };
  const metadata = { binding: f.expected, upperRevision: cut, entries: [{ recordId: a.id, metadata: f.metadata }, { recordId: b.id, metadata: null }] };
  assert.equal((await createRuntimeStore(() => f.reply("read_owner_vector_metadata", metadata)).readOwnerVectorMetadata(metadataRequest)).status, "ok");
  for (const mutate of [(r: any) => { r.upperRevision = null; }, (r: any) => { r.upperRevision = "9007199254740994"; }, (r: any) => { r.entries.reverse(); }, (r: any) => { r.entries[0].metadata.payloadDigest = b.payloadDigest; }, (r: any) => { r.entries[0].metadata.byteDigest = "bad"; }, (r: any) => { r.entries[0].metadata.inputDigest = "bad"; }, (r: any) => { r.entries[0].metadata.createdRevision = a.createdRevision; }]) {
    const r = structuredClone(metadata); mutate(r);
    assert.deepEqual(await createRuntimeStore(() => f.reply("read_owner_vector_metadata", r)).readOwnerVectorMetadata(metadataRequest), error("INVALID_REPLY"));
  }
  const page = { binding: f.expected, upperRevision: cut, headers: [a, b], hasMore: false };
  for (const patch of [{ upperRevision: null }, { upperRevision: "0" }, { headers: [b, a] }, { headers: [a, a] }, { headers: [], hasMore: true }]) {
    assert.deepEqual(await createRuntimeStore(() => f.reply("read_owner_record_headers", { ...page, ...patch })).readOwnerRecordHeaders({ ...f.owned, after: null, upperRevision: cut, limit: 2, maxBytes }), error("INVALID_REPLY"));
  }
  assert.deepEqual(await createRuntimeStore(() => f.reply("read_owner_record_headers", page)).readOwnerRecordHeaders({ ...f.owned, after: a, upperRevision: cut, limit: 2, maxBytes }), error("INVALID_REPLY"));
});

test("owner vectors: invalid input is refused before dispatch and lineage is included in aggregate limits", async () => {
  const f = fixture(), [a] = f.headers;
  let calls = 0;
  const store = createRuntimeStore(() => { calls++; throw Error("must not run"); });
  const metadata = { ...f.owned, space, candidateHeaders: [a], upperRevision: cut, maxBytes };
  for (const patch of [{ upperRevision: null }, { upperRevision: 0 }, { candidateHeaders: [] }, { candidateHeaders: [a, a] }, { expected: { ...f.expected, activeWindow: "0" } }, { expected: { ...f.expected, owner: { ...f.expected.owner, nativeGeneration: null } } }, { scope: { ...f.scoped.scope, sessionId: "foreign" } }]) assert.deepEqual(await store.readOwnerVectorMetadata({ ...metadata, ...patch } as any), error("INVALID_REQUEST"));
  assert.deepEqual(await store.readOwnerRecordHeaders({ ...f.owned, after: a, upperRevision: null, limit: 1, maxBytes }), error("INVALID_REQUEST"));
  for (const values of [[0, 0], [1, NaN], [1], new Array(2)]) assert.deepEqual(await store.putOwnerVectors({ ...f.owned, space, items: [{ header: a, inputDigest, values }] }), error("INVALID_REQUEST"));
  const classified = { kind: "classified" as const, catalogId: "catalog", labelIds: Array.from({ length: 64 }, (_, i) => String(i).padEnd(1024, "x")), basis: "inherited" as const, explanation: null };
  const headers = Array.from({ length: 128 }, (_, i) => resign({ ...a, id: `header-${i}`, admittedClassification: classified }));
  assert.deepEqual(await store.readOwnerVectorMetadata({ ...metadata, candidateHeaders: headers }), error("INVALID_REQUEST"));
  assert.equal(calls, 0);
});

test("owner vectors: requests own identity and values before await; unknown puts never retry", async () => {
  const f = fixture(), [a] = f.headers;
  const input = structuredClone({ ...f.owned, space, items: [{ header: a, inputDigest, values: [1, 0] }] });
  let captured = "", calls = 0, release!: (v: string) => void;
  const store = createRuntimeStore(json => { calls++; captured = json; return new Promise<string>(resolve => { release = resolve; }); });
  const pending = store.putOwnerVectors(input);
  input.expected.activeWindow = "2"; input.expected.owner.sessionId = "mutated"; input.scope.nativeGeneration = "changed"; input.items[0].values[0] = 0;
  assert.deepEqual(JSON.parse(captured).command.items[0].values, [1, 0]);
  release(f.reply("put_owner_vectors", { binding: f.expected, revision: cut, inserted: 1, existing: 0 }));
  assert.equal((await pending).status, "ok"); assert.equal(calls, 1);
  const request = { ...f.owned, space, items: [{ header: a, inputDigest, values: [1, 0] }] };
  calls = 0;
  const unknown = createRuntimeStore(() => { calls++; throw Error("unknown effect"); });
  assert.deepEqual(await unknown.putOwnerVectors(request), error("NATIVE_FAILURE")); assert.equal(calls, 1);
  for (const encoded of ["", "null", "{}", JSON.stringify(error("VECTOR_BINDING_CONFLICT"))]) {
    const r = await createRuntimeStore(() => encoded).putOwnerVectors(request);
    assert.deepEqual(r, error(encoded.includes("VECTOR_BINDING_CONFLICT") ? "VECTOR_BINDING_CONFLICT" : "INVALID_REPLY"));
  }
  const capturedRequest = captureRuntimeRequest("put_owner_vectors", request);
  assert.equal((capturedRequest.command.scope as { nativeGeneration: string }).nativeGeneration, "capture-generation");
  assert.equal("nativeGeneration" in (capturedRequest.command.expected as typeof f.expected).owner, false);
});
