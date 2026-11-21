import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { parseOmConfig } from "../config.ts";
import type { MemoryRecord, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { DatabaseSync } from "../../../core/src/test-fixtures/sqlite-subprocess.ts";
import { createAcceptedCapture } from "./accepted-capture.ts";
import { actualStore, captureFixture, gate, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import { activation, config, fixture, server, syntheticAuth } from "./embedding-test-fixture.ts";
import { prepareEmbedding } from "./embeddings.ts";
import { indexSpace, verifyIndexEmbedding } from "./indexing.ts";
import type { IndexPageResult } from "./indexing.ts";

type Fixture = Awaited<ReturnType<typeof fixture>>;
const ok = <T>(r: RuntimeResult<T>): T => { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; };
const available = <T extends { status: string }>(r: T): Extract<T, { status: "ok" }> => { assert.equal(r.status, "ok", JSON.stringify(r)); return r as Extract<T, { status: "ok" }>; };
const scopedArgs = (f: Fixture) => ({ databasePath: f.databasePath, scope: f.scope });
const pageRequest = { after: null, upperRevision: null };
function knownReply(body: string) {
  const request = JSON.parse(body);
  return JSON.stringify({ model: request.model, data: request.input.map((text: string, index: number) => ({ index,
    embedding: text === "query" || text.startsWith("Verified 0") || text === "best reflection" ? [1, 0] : text.startsWith("Verified 1") ? [0, 1] : [-1, 0] })) });
}
async function append(f: Fixture, batch: string, texts: readonly string[]) {
  const parsed = parseOmConfig(f.f.cfg.plugins.entries["observational-memory"].config); assert.equal(parsed.status, "enabled"); if (parsed.status !== "enabled") assert.fail();
  const consumer = createAcceptedCapture({ host: f.f.host, config: parsed.config, environment: target, loadSdk: async () => f.f.sdk, loadStore: async () => f.store });
  try { await consumer.commitTurn(f.f.turn(batch)); } finally { await consumer.dispose(); }
  const input = ok(await f.store.prepareObserver({ ...scopedArgs(f), processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
  const records = texts.map((text, i): MemoryRecord => ({ ...f.records[0], id: `${batch}-${i}`, text,
    derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }));
  ok(await f.store.commitObserver({ ...scopedArgs(f), input, records, batchId: batch }));
}
async function stages(f: Fixture) {
  return Promise.all((["observer", "reflector"] as const).map(stage => f.store.readStageProgress({ ...scopedArgs(f), processingStart: "0", stage })));
}
async function indexAll(scoped: Awaited<ReturnType<Fixture["attach"]>>["scoped"]) {
  let request: Parameters<typeof scoped.indexMemoryPage>[0] = pageRequest;
  const pages: Extract<IndexPageResult, { status: "ok" }>[] = [];
  do {
    const result = available(await scoped.indexMemoryPage(request)); pages.push(result);
    if (!result.hasMore) return pages;
    request = { after: result.after, upperRevision: result.upperRevision };
  } while (true);
}

test("real protected records of both kinds index in bounded pages, rank across pages deterministically and retain reset archives", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url);
  try {
    const reflectionInput = ok(await f.store.prepareReflector({ ...scopedArgs(f), processingStart: "0", limit: 64, maxBytes: 2097152 })); assert.ok(reflectionInput);
    ok(await f.store.commitReflector({ ...scopedArgs(f), input: reflectionInput, batchId: "reflection", records: [{ ...f.records[0], id: "reflection", text: "best reflection", derivation: { kind: "reflection", observationIds: ["one", "two"] } }] }));
    await append(f, "many", Array(64).fill("other")); await append(f, "more", Array(3).fill("other"));
    let bodies = 0, metadata = 0, ranks = 0;
    const { scoped } = await f.attach({ loadStore: async () => ({ ...f.store,
      async readRecordBound(r) { bodies++; return f.store.readRecordBound(r); },
      async readVectorMetadata(r) { metadata++; assert.equal(r.upperRevision, null); return f.store.readVectorMetadata(r); },
      async rankVectors(r) { ranks++; assert.ok(r.candidateHeaders.length <= 96); return f.store.rankVectors(r); },
    }) });
    const checkpoint = await scoped.readCheckpoint(), before = await stages(f);
    const pages = await indexAll(scoped);
    assert.deepEqual(pages.map(p => p.examined), [16, 16, 16, 16, 6]); assert.equal(bodies, 70); assert.equal(metadata, 5);
    assert.ok(pages.every(p => p.coverage === "page_metadata_only"));
    assert.equal(pages.reduce((n, p) => n + p.inserted, 0), 70);
    const search = available(await scoped.searchMemoryHeaders({ text: "query", limit: 2, maxRecords: 4096 }));
    assert.equal(search.availability, "complete"); assert.equal(search.examined, 70); assert.equal(search.missing, 0); assert.equal(ranks, 2);
    assert.deepEqual(search.hits.map(h => [h.header.id, h.header.kind, h.score]), [["one", "observation", 1], ["reflection", "reflection", 1]]);
    assert.equal(search.space.endpointDigest, `om-embedding-endpoint-v1-sha256:${createHash("sha256").update("om-embedding-endpoint-v1\0").update(`${http.url.replace(/\/$/, "")}/embeddings`).digest("hex")}`);
    assert.ok(http.requests.every(r => r.auth === "Bearer synthetic-fixture-key" && r.url === "/v1/embeddings"));
    const limited = available(await scoped.searchMemoryHeaders({ text: "query", limit: 1, maxRecords: 1 }));
    assert.equal(limited.availability, "partial"); assert.deepEqual(limited.partialReasons, ["scan_limit"]); assert.equal(limited.examined, 1); assert.equal(limited.hasMore, true);
    assert.deepEqual(await scoped.readCheckpoint(), checkpoint); assert.deepEqual(await stages(f), before);
    assert.equal((await f.store.resetLocator({ databasePath: f.databasePath, locator: f.locator })).status, "ok");
    const calls = http.requests.length, auth = f.authCalls(), oldBodies = bodies;
    const repeated = await indexAll(scoped);
    assert.equal(repeated.reduce((n, p) => n + p.present, 0), 70); assert.equal(bodies, oldBodies); assert.equal(http.requests.length, calls); assert.equal(f.authCalls(), auth);
    const retained = available(await scoped.searchMemoryHeaders({ text: "query", limit: 2, maxRecords: 4096 }));
    assert.deepEqual(retained.hits, search.hits); assert.equal(retained.availability, "complete");
  } finally { await f.close(); await http.close(); }
});

test("old record cuts do not hide new vector writes or include later records; profile and destination changes report missing, not complete empty", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url);
  try {
    const { scoped, access } = await f.attach();
    const range = ok(await f.store.readRecordHeaders({ ...scopedArgs(f), ...pageRequest, limit: 16, maxBytes: 2097152 }));
    await append(f, "later", ["later"]);
    const old = available(await scoped.indexMemoryPage({ after: null, upperRevision: range.upperRevision }));
    assert.equal(old.examined, 2); assert.equal(old.inserted, 2);
    const again = available(await scoped.indexMemoryPage({ after: null, upperRevision: range.upperRevision }));
    assert.equal(again.present, 2); assert.equal(again.inserted, 0);
    const partial = available(await scoped.searchMemoryHeaders({ text: "query", limit: 32, maxRecords: 4096 }));
    assert.equal(partial.missing, 1); assert.deepEqual(partial.partialReasons, ["missing_vectors"]);
    const all = available(await scoped.indexMemoryPage(pageRequest)); assert.equal(all.present, 2); assert.equal(all.inserted, 1);
    await access.dispose();
    f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion = "space-2";
    const changed = await f.attach();
    const missing = available(await changed.scoped.searchMemoryHeaders({ text: "query", limit: 2, maxRecords: 2 }));
    assert.deepEqual(missing.partialReasons, ["missing_vectors", "scan_limit"]); assert.deepEqual(missing.hits, []); assert.equal(missing.missing, 2);
    assert.notDeepEqual(missing.space, all.space); await changed.access.dispose();
    f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion = "space-1";
    f.f.cfg.plugins.entries["observational-memory"].config.embeddings.baseUrl = http.url.replace("/v1/", "/v2/");
    const destination = await f.attach();
    const absent = available(await destination.scoped.searchMemoryHeaders({ text: "query", limit: 2, maxRecords: 4096 }));
    assert.equal(absent.availability, "partial"); assert.equal(absent.missing, 3); assert.notEqual(absent.space.endpointDigest, all.space.endpointDigest);
  } finally { await f.close(); await http.close(); }
});

test("large page splits whole texts, preserves earlier successful batch on failure and explicitly rescans only missing rows", async () => {
  let failSecond = true;
  const http = await server((_req, res, body) => { if (failSecond && http.requests.length === 2) { res.writeHead(500); res.end(); } else res.end(knownReply(body)); });
  const f = await fixture(http.url);
  try {
    for (let i = 0; i < 3; i++) await append(f, `large-${i}`, ["x".repeat(40000)]);
    const { scoped } = await f.attach(), before = await stages(f);
    assert.deepEqual(await scoped.indexMemoryPage(pageRequest), { status: "unavailable", code: "http_error" });
    assert.equal(http.requests.length, 2);
    const space = indexSpace(f.f.cfg.plugins.entries["observational-memory"].config.embeddings);
    const range = ok(await f.store.readRecordHeaders({ ...scopedArgs(f), ...pageRequest, limit: 16, maxBytes: 2097152 }));
    const presence = ok(await f.store.readVectorMetadata({ ...scopedArgs(f), space, candidateHeaders: range.headers, upperRevision: null, maxBytes: 2097152 }));
    assert.deepEqual(presence.entries.map(e => !!e.metadata), [true, true, true, false, false]);
    failSecond = false;
    const done = available(await scoped.indexMemoryPage(pageRequest)); assert.equal(done.present, 3); assert.equal(done.inserted, 2); assert.equal(done.examined, 5);
    assert.equal(http.requests.length, 4);
    assert.deepEqual(http.requests.map(r => JSON.parse(r.body).input.length), [3, 1, 1, 1]);
    assert.ok(http.requests.every(r => JSON.parse(r.body).input.reduce((n: number, s: string) => n + Buffer.byteLength(s), 0) <= 65536));
    assert.deepEqual(await stages(f), before);
  } finally { await f.close(); await http.close(); }
});

test("an issued unconfirmed write is not retried or described as rollback; disposal joins the native effect", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url), entered = gate(), release = gate();
  try {
    let puts = 0;
    const { scoped, access } = await f.attach({ loadStore: async () => ({ ...f.store, async putVectors(r) {
      puts++; const reply = await f.store.putVectors(r); entered.release(); await release.promise; return reply;
    } }) });
    const controller = new AbortController(), pending = scoped.indexMemoryPage({ ...pageRequest, signal: controller.signal });
    await entered.promise; controller.abort();
    let disposed = false; const disposing = access.dispose().then(() => { disposed = true; }); await Promise.resolve(); assert.equal(disposed, false);
    release.release(); assert.deepEqual(await pending, { status: "unavailable", code: "commit_unconfirmed" }); await disposing;
    assert.equal(puts, 1); assert.equal(http.requests.length, 1);
    const fresh = await f.attach(), again = available(await fresh.scoped.indexMemoryPage(pageRequest));
    assert.equal(again.present, 2); assert.equal(again.inserted, 0); assert.equal(http.requests.length, 1);
  } finally { release.release(); await f.close(); await http.close(); }
});

test("actor, restrictive, foreign and invalid inputs refuse before protected vector/body effects; stage grants cannot rank", async () => {
  const http = await server(() => assert.fail("denied HTTP")), f = await fixture(http.url), restricted = await fixture(http.url, true);
  try {
    let bodies = 0, vectors = 0, enumeration = 0;
    const watching = (store: RuntimeStore): RuntimeStore => ({ ...store,
      async readRecordHeaders(r) { enumeration++; return store.readRecordHeaders(r); },
      async readRecordBound(r) { bodies++; return store.readRecordBound(r); },
      async readVectorMetadata(r) { vectors++; return store.readVectorMetadata(r); },
      async putVectors(r) { vectors++; return store.putVectors(r); },
      async rankVectors(r) { vectors++; return store.rankVectors(r); },
    });
    const actor = await f.attach({ assertActorInvocationCurrent() {}, loadStore: async () => watching(f.store) });
    assert.notEqual((await actor.scoped.indexMemoryPage(pageRequest)).status, "ok");
    assert.notEqual((await actor.scoped.searchMemoryHeaders({ text: "query", limit: 1, maxRecords: 1 })).status, "ok"); assert.equal(enumeration, 0);
    for (const mode of ["required", "custom"] as const) await assert.rejects(f.attach({ policy: { mode }, loadStore: async () => watching(f.store) }));
    const normal = await f.attach({ loadStore: async () => watching(f.store) });
    const header = ok(await f.store.readRecordHeader({ ...scopedArgs(f), recordId: "one", upperRevision: null, maxBytes: 1048576 })); assert.ok(header.header);
    for (const request of [{ after: header.header, upperRevision: null }, { after: { ...header.header, scope: { ...f.scope, sessionId: "foreign" } }, upperRevision: header.upperRevision }, { ...pageRequest, extra: true }]) {
      assert.deepEqual(await normal.scoped.indexMemoryPage(request), { status: "unavailable", code: "invalid_input" });
    }
    for (const request of [{ text: "query", limit: 0, maxRecords: 1 }, { text: "query", limit: 1, maxRecords: 4097 }, { text: "x".repeat(8193), limit: 1, maxRecords: 1 }]) assert.deepEqual(await normal.scoped.searchMemoryHeaders(request), { status: "unavailable", code: "invalid_input" });
    const denied = await restricted.attach({ loadStore: async () => watching(restricted.store) });
    assert.notEqual((await denied.scoped.indexMemoryPage(pageRequest)).status, "ok"); assert.equal(vectors, 0); assert.equal(bodies, 0);
    const manifest = [{ kind: "observation" as const, id: header.header.id, scope: { ...f.scope, nativeGeneration: f.scope.nativeGeneration ?? undefined }, contentDigest: header.header.payloadDigest, classification: header.header.admittedClassification }];
    const stage = normal.scoped.createStagePolicy(manifest);
    assert.notEqual((await stage.guard({ action: "search_rank", manifest }, () => assert.fail("stage must not rank"))).status, "allowed"); stage.dispose();
    assert.equal(f.authCalls(), 0); assert.equal(restricted.authCalls(), 0); assert.equal(http.requests.length, 0);
    await normal.access.dispose(); delete f.f.cfg.plugins.entries["observational-memory"].config.embeddings;
    const disabled = await f.attach({ loadStore: async () => watching(f.store) }), reads = enumeration;
    assert.deepEqual(await disabled.scoped.indexMemoryPage(pageRequest), { status: "unavailable", code: "disabled" });
    assert.deepEqual(await disabled.scoped.searchMemoryHeaders({ text: "query", limit: 1, maxRecords: 1 }), { status: "unavailable", code: "disabled" });
    assert.equal(enumeration, reads);
  } finally { await f.close(); await restricted.close(); await http.close(); }
});

test("owned page anchor/query survives awaits, while cancellation/configuration changes withhold write and ranking", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url);
  try {
    const range = ok(await f.store.readRecordHeaders({ ...scopedArgs(f), ...pageRequest, limit: 1, maxBytes: 2097152 }));
    const request = { after: { ...range.headers[0] }, upperRevision: range.upperRevision };
    const { scoped } = await f.attach();
    const pending = scoped.indexMemoryPage(request); request.after.id = "mutated"; request.upperRevision = "0";
    const indexed = available(await pending); assert.equal(indexed.examined, 1); assert.equal(indexed.after?.id, "two");
    for (const mode of ["query-mutation", "cancel", "config"] as const) {
      const entered = gate(), release = gate(); let puts = 0, ranks = 0;
      const operation = await f.attach({ loadStore: async () => ({ ...f.store,
        async putVectors(r) { puts++; return f.store.putVectors(r); }, async rankVectors(r) { ranks++; return f.store.rankVectors(r); },
      }) });
      f.f.api.runtime.modelAuth.resolveApiKeyForProvider = async () => { entered.release(); await release.promise; return syntheticAuth; };
      const controller = new AbortController(), query = { text: "query", limit: 1, maxRecords: 1, signal: controller.signal };
      const work = mode === "query-mutation" ? operation.scoped.searchMemoryHeaders(query) : operation.scoped.indexMemoryPage({ ...pageRequest, signal: controller.signal });
      await entered.promise;
      query.text = "mutated"; query.maxRecords = 4096;
      if (mode === "cancel") controller.abort();
      if (mode === "config") f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion = "changed";
      release.release(); const result = await work;
      if (mode === "query-mutation") { available(result); assert.equal(ranks, 1); assert.equal(JSON.parse(http.requests.at(-1)!.body).input[0], "query"); }
      else { assert.notEqual(result.status, "ok"); assert.equal(puts, 0); assert.equal(ranks, 0); }
      await operation.access.dispose();
      if (mode === "config") f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion = "space-1";
    }
  } finally { await f.close(); await http.close(); }
});

test("post-HTTP authority changes prevent native writes/ranking and disposal joins the held authority read", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body)));
  try {
    for (const operation of ["index", "search"] as const) for (const stop of ["config", "cancel", "close"] as const) {
      const f = await fixture(http.url), entered = gate(), release = gate();
      try {
        let responseIssued = false, vectorEffects = 0;
        const controller = new AbortController();
        const { scoped, access } = await f.attach({ embeddingDependencies: { ...f.dependencies,
          async fetch(input, init) { const result = await globalThis.fetch(input, init); responseIssued = true; return result; },
        }, loadStore: async () => ({ ...f.store,
          async readCheckpoint(r) { if (responseIssued) { responseIssued = false; entered.release(); await release.promise; } return f.store.readCheckpoint(r); },
          async putVectors(r) { vectorEffects++; return f.store.putVectors(r); },
          async rankVectors(r) { vectorEffects++; return f.store.rankVectors(r); },
        }) });
        const pending = operation === "index" ? scoped.indexMemoryPage({ ...pageRequest, signal: controller.signal })
          : scoped.searchMemoryHeaders({ text: "query", limit: 1, maxRecords: 1, signal: controller.signal });
        await entered.promise;
        assert.equal(f.authCalls(), 1);
        if (stop === "config") f.f.cfg.plugins.entries["observational-memory"].config.embeddings.profileVersion = "changed";
        if (stop === "cancel") controller.abort();
        if (stop === "close") {
          let disposed = false; const disposing = access.dispose().then(() => { disposed = true; }); await Promise.resolve(); assert.equal(disposed, false);
          release.release(); await disposing;
        } else release.release();
        assert.notEqual((await pending).status, "ok"); assert.equal(vectorEffects, 0, `${operation}/${stop}`);
      } finally { release.release(); await f.close(); }
    }
  } finally { await http.close(); }
});

test("actual successful embedding correspondence rejects swapped result identities, digest, manifest and profile before index use", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url);
  try {
    const { scoped } = await f.attach(), result = await scoped.embedRecords({ recordIds: ["one", "two"], upperRevision: null });
    assert.equal(result.status, "ok"); if (result.status !== "ok") assert.fail();
    const config = f.f.cfg.plugins.entries["observational-memory"].config.embeddings, space = indexSpace(config);
    const prepared = prepareEmbedding(config, result.manifest, f.records.map(r => r.text), "documents");
    verifyIndexEmbedding(prepared, result, space);
    for (const field of ["vectors", "manifest", "digest", "profile", "inputs"] as const) {
      const changed: any = structuredClone(result);
      if (field === "vectors") changed.vectors.reverse();
      if (field === "manifest") changed.manifest[0].contentDigest = changed.manifest[1].contentDigest;
      if (field === "digest") changed.embedding.inputs[0].serializedDigest = changed.embedding.inputs[1].serializedDigest;
      if (field === "profile") changed.embedding.profile.profileVersion = "wrong";
      if (field === "inputs") changed.embedding.inputs.reverse();
      assert.throws(() => verifyIndexEmbedding(prepared, changed, space), field);
    }
  } finally { await f.close(); await http.close(); }
});

test("actual empty archive can skip query HTTP only after protected metadata and query policy checks", async () => {
  const f = await captureFixture(), store = actualStore();
  let binding: Awaited<ReturnType<typeof createSessionAccess>> | undefined;
  try {
    const consumer = f.consumer(); await consumer.commitTurn(f.turn()); await consumer.dispose();
    f.cfg.plugins.entries["observational-memory"].config.embeddings = config("http://127.0.0.1:1/v1/");
    const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); assert.equal(parsed.status, "enabled"); if (parsed.status !== "enabled") assert.fail();
    let headers = 0;
    binding = await createSessionAccess(activation, { host: f.host, config: parsed.config, environment: target, loadSdk: async () => f.sdk,
      loadStore: async () => ({ ...store, async readRecordHeaders(r) { headers++; return store.readRecordHeaders(r); } }),
      embeddingDependencies: { fetch() { assert.fail("empty archive HTTP"); }, loadMarkerPredicate() { assert.fail("empty archive auth"); } } });
    assert.equal(binding.status, "attached"); if (binding.status !== "attached") assert.fail();
    const scoped = binding.binding.forScope((await binding.binding.discoverScopes())[0]);
    const empty = available(await scoped.searchMemoryHeaders({ text: "query", limit: 1, maxRecords: 1 }));
    assert.equal(empty.availability, "complete"); assert.equal(empty.examined, 0); assert.equal(empty.missing, 0); assert.deepEqual(empty.hits, []); assert.equal(headers, 1);
    const page = available(await scoped.indexMemoryPage(pageRequest)); assert.equal(page.examined, 0); assert.equal(page.after, null); assert.equal(page.hasMore, false);
  } finally { if (binding?.status === "attached") await binding.binding.dispose(); await f.clean(); }
});

test("metadata reply mismatch and corrupt native vectors refuse instead of becoming successful empty search", async () => {
  const http = await server((_req, res, body) => res.end(knownReply(body))), f = await fixture(http.url);
  try {
    const normal = await f.attach(); available(await normal.scoped.indexMemoryPage(pageRequest));
    const changed = await f.attach({ loadStore: async () => ({ ...f.store, async readVectorMetadata(r) {
      const reply = await f.store.readVectorMetadata(r); if (reply.status === "ok") return { ...reply, result: { ...reply.result, entries: [...reply.result.entries].reverse() } }; return reply;
    } }) });
    assert.notEqual((await changed.scoped.indexMemoryPage(pageRequest)).status, "ok");
    const db = new DatabaseSync(f.databasePath); db.exec("UPDATE vectors SET vector_bytes=zeroblob(16)"); db.close();
    const presence = available(await normal.scoped.indexMemoryPage(pageRequest)); assert.equal(presence.present, 2);
    assert.notEqual((await normal.scoped.searchMemoryHeaders({ text: "query", limit: 2, maxRecords: 4096 })).status, "ok");
  } finally { await f.close(); await http.close(); }
});
