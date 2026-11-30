import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { captureRuntimeRequest } from "./runtime-store-wire.ts";
import type { RecordHeader, RuntimeScope, VectorSpace } from "./runtime-store.ts";

const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const scoped = { databasePath: "/synthetic/not-opened.sqlite", scope };
const space: VectorSpace = { formatVersion: 1, protocol: "openai-compatible", provider: "provider", model: "model", profileVersion: "v1", dimensions: 2, endpointDigest: `om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`, textRecipe: "raw-text-json-string-v1" };
const inputDigest = `om-embedding-input-v1-sha256:${"b".repeat(64)}`;
function header(id: string, createdRevision = "9007199254740993", appendOrdinal = "0"): RecordHeader { return { scope, id, kind: "observation", createdRevision, appendOrdinal, admittedClassification: { kind: "not_configured" }, payloadDigest: `om-record-payload-v1-sha256:${"c".repeat(64)}` }; }
const a = header("z"), b = header("a", a.createdRevision, "1"), cut = "9007199254740995";
const failure = (code: string) => ({ wireVersion: 3, status: "error", code });
function reply<T>(operation: string, result: T) { return { wireVersion: 3, status: "ok", operation, scope, result }; }
function metadata(h = a) { return { payloadDigest: h.payloadDigest, inputDigest, byteDigest: `om-vector-bytes-v1-sha256:${"d".repeat(64)}`, createdRevision: "9007199254740994" }; }

test("vector requests strictly own nested data without getters, proxies, sparse or duplicate arrays", async () => {
  let called = false;
  const store = createRuntimeStore(() => { called = true; throw Error(); });
  const base = { ...scoped, space, items: [{ header: a, inputDigest, values: [1, 0] }] };
  const badValues: unknown[] = [[0, 0], [1], [1, Infinity], [NaN, 1], ["1", 0], new Array(2), new Proxy([1, 0], { get() { throw Error("must not run"); } })];
  const accessor = [1, 0]; Object.defineProperty(accessor, "0", { get() { throw Error("must not run"); }, enumerable: true }); badValues.push(accessor);
  for (const v of badValues) assert.deepEqual(await store.putVectors({ ...base, items: [{ ...base.items[0], values: v }] } as any), failure("INVALID_REQUEST"));
  for (const patch of [{ items: [] }, { items: [...base.items, ...base.items] }, { items: Array(17).fill(base.items[0]) }, { space: { ...space, dimensions: 4097 } }, { space: { ...space, endpointDigest: "a".repeat(64) } }, { space: { ...space, provider: "\ud800" } }, { space: { ...space, extra: true } }, { get space() { throw Error("must not run"); } }, { items: [{ ...base.items[0], inputDigest: "b".repeat(64) }] }, { items: [{ ...base.items[0], header: { ...a, scope: { ...scope, lineageId: "foreign" } } }] }, { items: [{ ...base.items[0], header: { ...a, createdRevision: 9007199254740993 } }] }]) {
    // Preserve accessors in this test, rather than evaluating them via spread.
    const request = Object.defineProperties({ ...base }, Object.getOwnPropertyDescriptors(patch));
    assert.deepEqual(await store.putVectors(request as any), failure("INVALID_REQUEST"));
  }
  for (const patch of [{ candidateHeaders: [] }, { candidateHeaders: [a, a] }, { limit: 33 }, { upperRevision: null }, { maxBytes: 2097153 }, { upperRevision: "09007199254740995" }, { upperRevision: "9223372036854775808" }]) assert.deepEqual(await store.rankVectors({ ...scoped, space, candidateHeaders: [a], queryValues: [1, 0], upperRevision: cut, limit: 1, maxBytes: 2097152, ...patch } as any), failure("INVALID_REQUEST"));
  assert.deepEqual(await store.readRecordHeaders({ ...scoped, after: a, upperRevision: null, limit: 1, maxBytes: 2097152 }), failure("INVALID_REQUEST"));
  assert.deepEqual(await store.readRecordHeaders({ ...scoped, after: null, upperRevision: null, limit: 65, maxBytes: 2097152 }), failure("INVALID_REQUEST"));
  assert.equal(called, false);
});

test("vector input ceiling is enforced before native dispatch", async () => {
  const admittedClassification = { kind: "classified" as const, catalogId: "catalog", labelIds: Array.from({ length: 64 }, (_, i) => `${i}`.padEnd(1024, "x")), basis: "inherited" as const, explanation: null };
  const candidateHeaders = Array.from({ length: 128 }, (_, i) => ({ ...a, id: `header-${i}`, admittedClassification }));
  let calls = 0;
  const store = createRuntimeStore(() => { calls++; throw Error(); });
  assert.deepEqual(await store.readVectorMetadata({ ...scoped, space, candidateHeaders, upperRevision: cut, maxBytes: 2097152 }), failure("INVALID_REQUEST"));
  assert.deepEqual(await store.rankVectors({ ...scoped, space, candidateHeaders, queryValues: [1, 0], upperRevision: cut, limit: 1, maxBytes: 2097152 }), failure("INVALID_REQUEST"));
  assert.equal(calls, 0);
});

test("header pages enforce lossless cut, exact scope and strictly increasing coordinates", async () => {
  const request = { ...scoped, after: null, upperRevision: cut, limit: 2, maxBytes: 2097152 };
  const valid = reply("read_record_headers", { upperRevision: cut, headers: [a, b], hasMore: true });
  assert.equal((await createRuntimeStore(() => JSON.stringify(valid)).readRecordHeaders(request)).status, "ok");
  for (const change of [(r:any) => r.result.headers.reverse(), (r:any) => r.result.headers.push(a), (r:any) => r.result.headers.splice(1), (r:any) => r.result.headers[1].appendOrdinal = "0", (r:any) => r.result.headers[0].scope.sessionKey = "foreign", (r:any) => r.result.upperRevision = "9007199254740996", (r:any) => r.result.headers[0].createdRevision = "9007199254740996", (r:any) => r.result.headers = [], (r:any) => r.result.text = "body", (r:any) => r.operation = "read_record_header"]) {
    const r = structuredClone(valid); change(r); assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readRecordHeaders(request), failure("INVALID_REPLY"));
  }
  assert.deepEqual(await createRuntimeStore(() => JSON.stringify(valid)).readRecordHeaders({ ...request, after: a }), failure("INVALID_REPLY"));
  assert.deepEqual(await createRuntimeStore(() => JSON.stringify(valid)).readRecordHeaders({ ...request, maxBytes: 1 }), failure("INVALID_REPLY"));
});

test("metadata replies require exact order, payload identities, nullable entries and creation range", async () => {
  const request = { ...scoped, space, candidateHeaders: [a, b], upperRevision: cut, maxBytes: 2097152 };
  const valid = reply("read_vector_metadata", { upperRevision: cut, entries: [{ recordId: a.id, metadata: metadata() }, { recordId: b.id, metadata: null }] });
  assert.equal((await createRuntimeStore(() => JSON.stringify(valid)).readVectorMetadata(request)).status, "ok");
  const changes = [(r:any) => r.result.entries.reverse(), (r:any) => r.result.entries.pop(), (r:any) => delete r.result.entries[1].metadata, (r:any) => r.result.entries[0].metadata.payloadDigest = `om-record-payload-v1-sha256:${"e".repeat(64)}`, (r:any) => r.result.entries[0].metadata.inputDigest = "invalid", (r:any) => r.result.entries[0].metadata.byteDigest = "invalid", (r:any) => r.result.entries[0].metadata.createdRevision = a.createdRevision, (r:any) => r.result.entries[0].metadata.createdRevision = "9007199254740996", (r:any) => r.result.entries[0].metadata.createdRevision = 1, (r:any) => r.result.entries[0].metadata.values = [1, 0], (r:any) => r.result.upperRevision = a.createdRevision];
  for (const change of changes) { const r = structuredClone(valid); change(r); assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readVectorMetadata(request), failure("INVALID_REPLY")); }
  for (const key of Object.keys(scope)) { const r:any = structuredClone(valid); r.scope[key] = "foreign"; assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readVectorMetadata(request), failure("INVALID_REPLY")); }
});

test("put replies bind counts and lossless revision without readiness aliases", async () => {
  const request = { ...scoped, space, items: [{ header: a, inputDigest, values: [1, 0] }] };
  const valid = reply("put_vectors", { revision: cut, inserted: 1, existing: 0 });
  assert.equal((await createRuntimeStore(() => JSON.stringify(valid)).putVectors(request)).status, "ok");
  for (const result of [{ revision: cut, inserted: 0, existing: 0 }, { revision: cut, inserted: -1, existing: 2 }, { revision: cut, inserted: 0.5, existing: 0.5 }, { revision: a.createdRevision, inserted: 0, existing: 1 }, { revision: 9007199254740995, inserted: 1, existing: 0 }, { revision: cut, inserted: 1, existing: 0, ready: true }]) assert.deepEqual(await createRuntimeStore(() => JSON.stringify({ ...valid, result })).putVectors(request), failure("INVALID_REPLY"));
  assert.deepEqual(await createRuntimeStore(() => JSON.stringify(failure("VECTOR_BINDING_CONFLICT"))).putVectors(request), failure("VECTOR_BINDING_CONFLICT"));
});

test("rank replies enforce exact candidate headers, deterministic ties, topK count and ordered disjoint missing IDs", async () => {
  const missing = header("missing", a.createdRevision, "2");
  const request = { ...scoped, space, queryValues: [1, 0], candidateHeaders: [b, missing, a], upperRevision: cut, limit: 2, maxBytes: 2097152 };
  const valid = reply("rank_vectors", { upperRevision: cut, hits: [{ header: a, score: 1 }, { header: b, score: 1 }], missingIds: [missing.id] });
  assert.equal((await createRuntimeStore(() => JSON.stringify(valid)).rankVectors(request)).status, "ok");
  const changes = [(r:any) => r.result.hits.reverse(), (r:any) => r.result.hits[0].score = 1.01, (r:any) => r.result.hits[0].score = null, (r:any) => r.result.hits[0].score = -0.5, (r:any) => r.result.hits[0].header.payloadDigest = `om-record-payload-v1-sha256:${"f".repeat(64)}`, (r:any) => r.result.hits[0].header.admittedClassification = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "not the captured header" }, (r:any) => r.result.hits[1] = r.result.hits[0], (r:any) => r.result.hits.pop(), (r:any) => r.result.missingIds.push(a.id), (r:any) => r.result.missingIds.push("foreign"), (r:any) => r.result.missingIds.push(missing.id), (r:any) => r.result.upperRevision = "9007199254740996", (r:any) => r.result.hits[0].values = [1, 0]];
  for (const change of changes) { const r = structuredClone(valid); change(r); assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).rankVectors(request), failure("INVALID_REPLY")); }
  const top = { ...valid, result: { ...valid.result, hits: [valid.result.hits[0]] } };
  assert.equal((await createRuntimeStore(() => JSON.stringify(top)).rankVectors({ ...request, limit: 1 })).status, "ok", "unreturned nonmissing candidates are legal beyond topK");
  const absent = reply("rank_vectors", { upperRevision: cut, hits: [], missingIds: [a.id, b.id] });
  assert.deepEqual(await createRuntimeStore(() => JSON.stringify(absent)).rankVectors({ ...request, candidateHeaders: [b, a] }), failure("INVALID_REPLY"));
});

test("pending vector calls validate against owned commands, not caller mutations", async () => {
  const request = structuredClone({ ...scoped, space, candidateHeaders: [a], upperRevision: cut, maxBytes: 2097152 });
  let finish!: (v: string) => void; let captured = "";
  const store = createRuntimeStore(json => { captured = json; return new Promise<string>(resolve => { finish = resolve; }); });
  const pending = store.readVectorMetadata(request);
  request.scope.sessionId = "mutated"; (request.space as any).model = "mutated"; (request.candidateHeaders[0] as any).payloadDigest = "mutated"; request.upperRevision = "1";
  const command = JSON.parse(captured).command;
  assert.equal(command.space.model, "model"); assert.equal(command.candidateHeaders[0].payloadDigest, a.payloadDigest); assert.equal(command.upperRevision, cut);
  finish(JSON.stringify(reply("read_vector_metadata", { upperRevision: cut, entries: [{ recordId: a.id, metadata: metadata() }] })));
  assert.equal((await pending).status, "ok");
  const put = structuredClone({ ...scoped, space, items: [{ header: a, inputDigest, values: [1, 0] }] });
  const p = store.putVectors(put); put.items[0].values[0] = 0; (put.items[0].header as any).createdRevision = cut;
  assert.deepEqual(JSON.parse(captured).command.items[0].values, [1, 0]);
  finish(JSON.stringify(reply("put_vectors", { revision: cut, inserted: 1, existing: 0 })));
  assert.equal((await p).status, "ok");
  const rank = structuredClone({ ...scoped, space, candidateHeaders: [a], queryValues: [1, 0], upperRevision: cut, limit: 1, maxBytes: 2097152 });
  const ranking = store.rankVectors(rank); rank.queryValues[0] = 0; rank.upperRevision = "0"; (rank.candidateHeaders[0] as any).id = "mutated";
  assert.deepEqual(JSON.parse(captured).command.queryValues, [1, 0]);
  finish(JSON.stringify(reply("rank_vectors", { upperRevision: cut, hits: [{ header: a, score: 1 }], missingIds: [] })));
  assert.equal((await ranking).status, "ok");
  const owned = captureRuntimeRequest("rank_vectors", { ...scoped, space, candidateHeaders: [a], queryValues: [1, 0], upperRevision: cut, limit: 1, maxBytes: 2097152 });
  assert.equal(JSON.parse(owned.json).wireVersion, 3);
});
