import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, existsSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import type { MemoryRecord, ObserverInput, RuntimeResult, RuntimeScope, VectorSpace } from "./runtime-store.ts";
import { DatabaseSync } from "./test-fixtures/sqlite-subprocess.ts";

const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const fixturePath = fileURLToPath(new URL("../../../target/debug/examples/native_admission_fixture", import.meta.url));
const binding = loadNativeBinding(addonPath), store = binding.runtimeStore;
const raw = createRequire(import.meta.url)(addonPath) as { runtimeStoreCommand(input: string): Promise<string> };
const MAX = 2097152;
const space: VectorSpace = { formatVersion: 1, protocol: "openai-compatible", provider: "fixture", model: "model", profileVersion: "v1", dimensions: 2, endpointDigest: `om-embedding-endpoint-v1-sha256:${"a".repeat(64)}`, textRecipe: "raw-text-json-string-v1" };
const inputDigest = `om-embedding-input-v1-sha256:${"b".repeat(64)}`;
const error = (code: string) => ({ wireVersion: 2, status: "error", code });
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") throw Error("expected success"); return r.result; }
function nonnull<T>(v: T | null): T { assert.notEqual(v, null); return v!; }
function capture(databasePath: string, scope: RuntimeScope, advancementId: string) {
  const messagesJson = '[{"role":"user","content":"protected source","timestamp":1}]';
  const anchor = { agentId: scope.agentId, nativeStoreId: scope.nativeStoreId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, nativeGeneration: scope.nativeGeneration, entryId: "entry", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null };
  return { databasePath, scope, captureFormat: "delivered-messages-json-v1" as const, messagesJson, target: { advancementId, owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: advancementId, role: "user" as const }, terminal: { ...anchor }, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256" as const, value: createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex") } } };
}
function record(id: string, input: ObserverInput): MemoryRecord {
  return { id, text: "protected body", metadata: { sourceTime: input.messages[0].binding.source.timestamp, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "classified", catalogId: "catalog", labelIds: ["protected"], basis: "inherited", explanation: null }, policyRevision: "policy", explanation: null }, derivation: { kind: "observation", sources: [input.messages[0].binding.source] } };
}
async function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "om-vector-bridge-")), databasePath = join(dir, "memory.sqlite");
  const locator = { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
  const acquired = await store.acquire({ databasePath, locator, nativeGeneration: null }); assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") throw Error();
  const scope = acquired.scope, scoped = { databasePath, scope };
  // Synthetic counter gap only, in a separate process. All record/vector data
  // below comes from real capture, stage publication and index APIs.
  const db = new DatabaseSync(databasePath); db.prepare("UPDATE scopes SET revision=?").run(9007199254740992n); db.close();
  async function append(advancement: string, ids: string[]) {
    ok(await store.capture(capture(databasePath, scope, advancement)));
    const input = nonnull(ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })));
    ok(await store.commitObserver({ ...scoped, batchId: advancement, input, records: ids.map(id => record(id, input)) }));
  }
  await append("A", ["z", "a", "missing"]);
  return { ...scoped, dir, locator, append, clean() { rmSync(dir, { recursive: true, force: true }); } };
}

test("actual vector bridge ranges reopen at a finite lossless cut, put first-wins and rank only supplied candidates", async () => {
  const f = await fixture();
  try {
    const scoped = { databasePath: f.databasePath, scope: f.scope };
    const range = { ...scoped, after: null, upperRevision: null, limit: 1, maxBytes: MAX };
    const first = ok(await store.readRecordHeaders(range));
    assert.equal(first.upperRevision, "9007199254740994"); assert.equal(first.headers[0].id, "z"); assert.equal(first.hasMore, true);
    assert.deepEqual(first.headers[0].admittedClassification, { kind: "classified", catalogId: "catalog", labelIds: ["protected"], basis: "inherited", explanation: null });
    await f.append("later", ["later"]);
    const next = ok(await loadNativeBinding(addonPath).runtimeStore.readRecordHeaders({ ...range, after: first.headers[0], upperRevision: first.upperRevision, limit: 64 }));
    assert.deepEqual(next.headers.map(h => h.id), ["a", "missing"]); assert.equal(next.hasMore, false);
    const candidateHeaders = [...first.headers, ...next.headers], [z, a] = candidateHeaders;
    const request = { ...scoped, space, candidateHeaders, upperRevision: first.upperRevision, maxBytes: MAX };
    assert.deepEqual(ok(await store.readVectorMetadata(request)).entries.map(e => e.metadata), [null, null, null]);
    const checkpoint = ok(await store.readCheckpoint(scoped));
    const items = [{ header: z, inputDigest, values: [1, 0] }, { header: a, inputDigest, values: [1, 0] }];
    const put = ok(await store.putVectors({ ...scoped, space, items }));
    assert.equal(put.revision, "9007199254740997"); assert.deepEqual({ inserted: put.inserted, existing: put.existing }, { inserted: 2, existing: 0 });
    const saved = readFileSync(f.databasePath);
    assert.deepEqual(ok(await store.putVectors({ ...scoped, space, items: items.map(i => ({ ...i, values: [-1, 0] })) })), { revision: put.revision, inserted: 0, existing: 2 });
    assert.deepEqual(readFileSync(f.databasePath), saved);
    assert.deepEqual(await store.putVectors({ ...scoped, space, items: [{ ...items[0], inputDigest: `om-embedding-input-v1-sha256:${"c".repeat(64)}` }] }), error("VECTOR_BINDING_CONFLICT"));
    assert.deepEqual(readFileSync(f.databasePath), saved);
    assert.deepEqual(ok(await store.readVectorMetadata(request)).entries.map(e => e.metadata), [null, null, null]);
    const current = ok(await store.readVectorMetadata({ ...request, upperRevision: null }));
    assert.equal(current.upperRevision, put.revision); assert.deepEqual(current.entries.map(e => e.recordId), candidateHeaders.map(h => h.id));
    assert.equal(current.entries[0].metadata?.createdRevision, put.revision); assert.equal(current.entries[0].metadata?.payloadDigest, z.payloadDigest); assert.equal(current.entries[2].metadata, null);
    assert.deepEqual(ok(await loadNativeBinding(addonPath).runtimeStore.readVectorMetadata({ ...request, upperRevision: null })), current);
    assert.deepEqual(ok(await store.readVectorMetadata({ ...request, space: { ...space, profileVersion: "v2" }, upperRevision: null })).entries.map(e => e.metadata), [null, null, null]);
    const rank = { ...request, queryValues: [1, 0], upperRevision: put.revision, limit: 1 };
    assert.deepEqual(ok(await store.rankVectors(rank)), { upperRevision: put.revision, hits: [{ header: z, score: 1 }], missingIds: ["missing"] });
    assert.deepEqual(ok(await store.rankVectors({ ...rank, limit: 32, candidateHeaders: [a, z] })).hits.map(h => h.header.id), ["z", "a"], "coordinate ties, not candidate or ID order");
    assert.deepEqual(ok(await store.rankVectors({ ...rank, upperRevision: first.upperRevision })), { upperRevision: first.upperRevision, hits: [], missingIds: candidateHeaders.map(h => h.id) });
    for (const method of [() => store.readRecordHeaders({ ...range, maxBytes: 1 }), () => store.readVectorMetadata({ ...request, upperRevision: null, maxBytes: 1 }), () => store.rankVectors({ ...rank, maxBytes: 1 })]) assert.deepEqual(await method(), error("TOO_LARGE"));
    assert.deepEqual(ok(await store.readCheckpoint(scoped)), checkpoint);
    assert.deepEqual(readFileSync(f.databasePath), saved, "metadata, ranking, no-op/conflict and refused bounds do not mutate");
    await store.resetLocator({ databasePath: f.databasePath, locator: f.locator });
    assert.deepEqual(ok(await store.readVectorMetadata({ ...request, upperRevision: null })), current);
    assert.deepEqual(ok(await store.rankVectors(rank)).hits, [{ header: z, score: 1 }]);
    const resetBefore = ok(await store.readCheckpoint(scoped));
    assert.deepEqual(ok(await store.putVectors({ ...scoped, space, items })), { revision: put.revision, inserted: 0, existing: 2 });
    assert.deepEqual(ok(await store.readCheckpoint(scoped)), resetBefore);
    ok(await store.retire(scoped));
    for (const call of [() => store.readRecordHeaders(range), () => store.readVectorMetadata(request), () => store.putVectors({ ...scoped, space, items }), () => store.rankVectors(rank)]) assert.deepEqual(await call(), error("RETIRED_SCOPE"));
    const db = new DatabaseSync(f.databasePath); assert.equal(db.prepare("SELECT count(*) AS n FROM vectors").get().n, 0); db.close();
  } finally { f.clean(); }
});

test("actual bridge metadata presence is not byte validity and range metadata never hydrates bodies", async () => {
  const f = await fixture();
  try {
    const scoped = { databasePath: f.databasePath, scope: f.scope };
    const range = { ...scoped, after: null, upperRevision: null, limit: 64, maxBytes: MAX };
    const page = ok(await store.readRecordHeaders(range)), header = page.headers[0];
    const item = { header, inputDigest, values: [1, 0] };
    const put = ok(await store.putVectors({ ...scoped, space, items: [item] }));
    const request = { ...scoped, space, candidateHeaders: [header], upperRevision: put.revision, maxBytes: MAX };
    const metadata = ok(await store.readVectorMetadata(request));
    const db = new DatabaseSync(f.databasePath);
    db.exec("UPDATE records SET payload='not JSON'; UPDATE vectors SET vector_bytes=zeroblob(16)"); db.close();
    const before = readFileSync(f.databasePath);
    assert.deepEqual(ok(await store.readRecordHeaders({ ...range, upperRevision: page.upperRevision })), page);
    assert.deepEqual(ok(await store.readVectorMetadata(request)), metadata);
    assert.deepEqual(await store.rankVectors({ ...request, queryValues: [1, 0], limit: 1 }), error("INVALID_STORED_DATA"));
    assert.deepEqual(await store.putVectors({ ...scoped, space, items: [item] }), error("INVALID_STORED_DATA"));
    assert.deepEqual(readFileSync(f.databasePath), before);
  } finally { f.clean(); }
});

test("raw native vector wire is strict and checks every candidate scope before database open", async () => {
  const f = await fixture();
  try {
    const scoped = { databasePath: f.databasePath, scope: f.scope };
    const page = ok(await store.readRecordHeaders({ ...scoped, after: null, upperRevision: null, limit: 64, maxBytes: MAX }));
    const header = page.headers[0], absent = join(f.dir, "must-not-open.sqlite");
    const commands = [
      { operation: "read_record_headers", after: header, upperRevision: page.upperRevision, limit: 1, maxBytes: MAX },
      { operation: "read_vector_metadata", space, candidateHeaders: [header], upperRevision: null, maxBytes: MAX },
      { operation: "put_vectors", space, items: [{ header, inputDigest, values: [1, 0] }] },
      { operation: "rank_vectors", space, candidateHeaders: [header], queryValues: [1, 0], upperRevision: page.upperRevision, limit: 1, maxBytes: MAX },
    ];
    const call = async (command: unknown, databasePath = f.databasePath) => JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 2, databasePath, command: { scope: f.scope, ...command as object } })));
    for (const original of commands) {
      for (const key of Object.keys(f.scope)) {
        const c:any = structuredClone(original);
        const supplied = c.after ?? c.items?.[0].header ?? c.candidateHeaders[0]; supplied.scope[key] = "foreign";
        assert.deepEqual(await call(c, absent), error("INVALID_REQUEST"));
      }
      assert.deepEqual(await call({ ...original, extra: true }), error("INVALID_REQUEST"));
    }
    assert.equal(existsSync(absent), false);
    for (const command of [
      { ...commands[0], after: header, upperRevision: null },
      { ...commands[0], after: undefined }, { ...commands[1], upperRevision: undefined },
      { ...commands[1], candidateHeaders: [header, header] },
      { ...commands[2], items: [{ header, inputDigest, values: [0, 0] }] },
      { ...commands[3], upperRevision: 9007199254740994 },
      { ...commands[3], space: { ...space, extra: true } },
    ]) assert.deepEqual(await call(command), error("INVALID_REQUEST"));
    const before = readFileSync(f.databasePath);
    assert.deepEqual(await store.putVectors({ ...scoped, space, items: [{ header, inputDigest, values: [1, 0] }, { header: { ...page.headers[1], payloadDigest: `om-record-payload-v1-sha256:${"f".repeat(64)}` }, inputDigest, values: [1, 0] }] }), error("READ_BINDING_MISMATCH"));
    assert.deepEqual(readFileSync(f.databasePath), before);
    const db = new DatabaseSync(f.databasePath); db.exec("PRAGMA user_version=9"); db.close();
    const old = readFileSync(f.databasePath);
    for (const command of commands) assert.deepEqual(await call(command), error("UNSUPPORTED_SCHEMA"));
    assert.deepEqual(readFileSync(f.databasePath), old);
  } finally { f.clean(); }
});

test("vector metadata and ranking stay readonly under a separate reserved writer", async () => {
  const f = await fixture(); let child: ReturnType<typeof spawn> | undefined; let closed: Promise<void> | undefined; let lines: ReturnType<typeof createInterface> | undefined;
  try {
    const scoped = { databasePath: f.databasePath, scope: f.scope };
    const range = { ...scoped, after: null, upperRevision: null, limit: 64, maxBytes: MAX };
    const page = ok(await store.readRecordHeaders(range)), header = page.headers[0];
    const put = ok(await store.putVectors({ ...scoped, space, items: [{ header, inputDigest, values: [1, 0] }] }));
    const request = { ...scoped, space, candidateHeaders: [header], upperRevision: put.revision, maxBytes: MAX };
    const before = readFileSync(f.databasePath);
    child = spawn(fixturePath, ["reserved", f.databasePath], { stdio: ["pipe", "pipe", "pipe"] });
    closed = new Promise((resolve, reject) => { child!.once("close", code => code === 0 ? resolve() : reject(Error("FIXTURE_FAILURE"))); child!.once("error", reject); });
    lines = createInterface({ input: child.stdout! });
    await new Promise<void>((resolve, reject) => { lines!.on("line", line => { if (line === "LOCKED") resolve(); }); child!.once("error", reject); child!.once("close", () => reject(Error("CLOSED_BEFORE_READY"))); });
    assert.deepEqual(ok(await store.readRecordHeaders({ ...range, upperRevision: page.upperRevision })), page);
    assert.equal(ok(await store.readVectorMetadata(request)).entries[0].metadata?.createdRevision, put.revision);
    assert.deepEqual(ok(await store.rankVectors({ ...request, queryValues: [1, 0], limit: 1 })).hits, [{ header, score: 1 }]);
    assert.deepEqual(await store.putVectors({ ...scoped, space: { ...space, profileVersion: "v2" }, items: [{ header, inputDigest, values: [1, 0] }] }), error("STORAGE_FAILURE"));
    assert.deepEqual(readFileSync(f.databasePath), before);
  } finally { child?.stdin?.end("release\n"); await closed; lines?.close(); f.clean(); }
});
