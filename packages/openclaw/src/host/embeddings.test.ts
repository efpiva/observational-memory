import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { embeddingDigest, EMBEDDING_LIMITS } from "../policy/embedding-binding.ts";
import { gate } from "./capture-test-fixture.ts";
import { config, syntheticAuth, server, reply, fixture } from "./embedding-test-fixture.ts";
import { createEmbeddingTransport, prepareEmbedding } from "./embeddings.ts";

test("real protected addon records reach exact /v1/embeddings bytes with ambient auth receiver and reordered vectors, without progress writes", async () => {
  const http = await server((_req, res, body) => { res.end(JSON.stringify(reply(body))); });
  const f = await fixture(http.url);
  try {
    assert.equal(f.authCalls(), 0); assert.equal(f.markerLoads(), 0);
    const { access, scoped } = await f.attach();
    const before = await readFile(f.databasePath), checkpoint = await scoped.readCheckpoint();
    const ids = ["two", "one"];
    const result = await scoped.embedRecords({ recordIds: ids, upperRevision: null });
    assert.equal(result.status, "ok", JSON.stringify(result)); if (result.status !== "ok") assert.fail();
    assert.equal(f.authCalls(), 1); assert.equal(f.markerLoads(), 1);
    assert.deepEqual(http.requests, [{ url: "/v1/embeddings", auth: "Bearer synthetic-fixture-key", body: JSON.stringify({ model: "fixture-model", input: [f.records[1].text, f.records[0].text], dimensions: 2, encoding_format: "float" }) }]);
    assert.deepEqual(result.vectors.map(v => [v.id, v.values]), [["two", [0.25, 0.5]], ["one", [1.25, 1.5]]]);
    assert.equal(result.embedding.bodyDigest, embeddingDigest("body", http.requests[0].body));
    assert.equal(result.embedding.inputs[0].serializedDigest, embeddingDigest("input", JSON.stringify(f.records[1].text)));
    assert.notEqual(result.manifest[0].contentDigest, result.embedding.inputs[0].serializedDigest);
    assert.ok(Object.isFrozen(result.vectors[0].values));
    assert.deepEqual(await scoped.readCheckpoint(), checkpoint); assert.deepEqual(await readFile(f.databasePath), before);
    assert.equal((await f.store.resetLocator({ databasePath: f.databasePath, locator: f.locator })).status, "ok");
    f.f.setSession("replacement");
    assert.equal((await scoped.embedRecords({ recordIds: ["one"], upperRevision: null })).status, "ok", "pre-reset archive eligibility is independent of active start/native generation");
    const queryInput = { text: "maintenance query é" }, queryPending = scoped.embedQuery(queryInput);
    queryInput.text = "caller mutation";
    const query = await queryPending;
    assert.equal(query.status, "ok"); if (query.status !== "ok") assert.fail();
    assert.equal(query.manifest[0].id, `query:${embeddingDigest("query", "maintenance query é")}`);
    assert.equal(query.manifest[0].classification.kind, "not_configured");
    assert.notEqual(query.manifest[0].contentDigest, query.embedding.inputs[0].serializedDigest);
    assert.equal(access.signal.aborted, false);
  } finally { await f.close(); await http.close(); }
});

test("restrictive, actor, missing, oversized and unsupported inputs refuse before body/auth/HTTP; generic stage grants remain denied", async () => {
  const http = await server(() => assert.fail("no send"));
  const restricted = await fixture(http.url, true), regular = await fixture(http.url);
  try {
    let bodies = 0; const store = restricted.store;
    const { scoped } = await restricted.attach({ loadStore: async () => ({ ...store, async readRecordBound(r) { bodies++; return store.readRecordBound(r); } }) });
    assert.notEqual((await scoped.embedRecords({ recordIds: ["one"], upperRevision: null })).status, "ok");
    assert.equal(bodies, 0); assert.equal(restricted.authCalls(), 0);
    const actor = await regular.attach({ assertActorInvocationCurrent() {} });
    assert.notEqual((await actor.scoped.embedRecords({ recordIds: ["one"], upperRevision: null })).status, "ok");
    assert.notEqual((await actor.scoped.embedQuery({ text: "no actor egress" })).status, "ok");
    const normal = await regular.attach();
    for (const recordIds of [["absent"], ["one", "one"], Array(17).fill("one")]) assert.notEqual((await normal.scoped.embedRecords({ recordIds, upperRevision: null })).status, "ok");
    for (const value of ["x".repeat(8193), "\ud800"]) assert.deepEqual(await normal.scoped.embedQuery({ text: value }), { status: "unavailable", code: "invalid_input" });
    const manifest: InputManifest = [{ kind: "observation", id: "one", contentDigest: "payload", classification: { kind: "not_configured" }, scope: { ...regular.scope, nativeGeneration: regular.scope.nativeGeneration ?? undefined } }];
    const stage = normal.scoped.createStagePolicy(manifest), prepared = prepareEmbedding(config(http.url), manifest, ["text"], "documents");
    assert.notEqual((await stage.guard(prepared.request, () => assert.fail("stage embedding"))).status, "allowed"); stage.dispose();
    await normal.access.dispose();
    regular.f.cfg.plugins.entries["observational-memory"].config.embeddings.dimensions = 4097;
    const unsupported = await regular.attach({ loadStore: async () => ({ ...regular.store,
      async readRecordHeader() { assert.fail("unsupported dimensions must precede protected headers/bodies"); },
      async readRecordBound() { assert.fail("unsupported dimensions body"); },
    }) });
    assert.deepEqual(await unsupported.scoped.embedRecords({ recordIds: ["one"], upperRevision: null }), { status: "unavailable", code: "invalid_input" });
    assert.equal(regular.authCalls(), 0); assert.equal(regular.markerLoads(), 0); assert.equal(http.requests.length, 0);
  } finally { await restricted.close(); await regular.close(); await http.close(); }
});

test("transport rejects missing binding and byte/destination/input correspondence changes before boundary/auth effects", async () => {
  const f = await fixture("http://127.0.0.1:1/v1");
  try {
    const manifest: InputManifest = [{ kind: "observation", id: "one", contentDigest: "payload", classification: { kind: "not_configured" }, scope: { ...f.scope, nativeGeneration: f.scope.nativeGeneration ?? undefined } }];
    const prepared = prepareEmbedding(config("http://127.0.0.1:1/v1"), manifest, ["text"], "documents");
    const invoke = createEmbeddingTransport(f.f.host, "main", () => f.f.cfg, f.dependencies);
    for (const changed of [
      { ...prepared, request: { action: "embedding_request", manifest } },
      { ...prepared, url: "http://127.0.0.1:1/other" },
      { ...prepared, body: prepared.body.replace("text", "changed") },
      { ...prepared, request: { ...prepared.request, embedding: { ...prepared.request.embedding, inputs: [{ ...prepared.request.embedding.inputs[0], id: "other" }] } } },
    ]) assert.notEqual((await invoke(changed as any, () => assert.fail("bad correspondence reached boundary"), new AbortController().signal)).status, "ok");
    assert.equal(f.authCalls(), 0); assert.equal(f.markerLoads(), 0);
  } finally { await f.close(); }
});

test("auth modes, unusable keys, native auth, markers and unavailable helper never reach HTTP or an alternative resolver", async () => {
  const http = await server(() => assert.fail("auth refusal must not send")), f = await fixture(http.url);
  try {
    const { scoped } = await f.attach();
    let resolutions = 0, alternative = 0;
    f.f.api.runtime.modelAuth.getRuntimeAuthForModel = () => { alternative++; assert.fail(); };
    for (const value of [undefined, {}, ...["oauth", "token", "aws", "none"].map(mode => ({ mode, apiKey: "synthetic" })),
      { ...syntheticAuth, nativeAuth: {} }, { ...syntheticAuth, apiKey: "" }, { ...syntheticAuth, apiKey: "white space" },
      { ...syntheticAuth, apiKey: "x".repeat(16385) }, { ...syntheticAuth, apiKey: "synthetic-marker" }]) {
      f.f.api.runtime.modelAuth.resolveApiKeyForProvider = async () => { resolutions++; return value; };
      assert.deepEqual(await scoped.embedQuery({ text: "query" }), { status: "unavailable", code: "auth_unavailable" });
    }
    assert.equal(resolutions, 11); assert.equal(alternative, 0); assert.equal(http.requests.length, 0);
    assert.equal(f.markerLoads(), 1, "helper is lazy and only usable explicit API keys reach it");
    const unavailable = await f.attach({ embeddingDependencies: { async loadMarkerPredicate() { throw new Error("SDK unavailable with protected detail"); } } });
    f.f.api.runtime.modelAuth.resolveApiKeyForProvider = async () => syntheticAuth;
    assert.deepEqual(await unavailable.scoped.embedQuery({ text: "query" }), { status: "unavailable", code: "auth_unavailable" });
    assert.equal(http.requests.length, 0);
  } finally { await f.close(); await http.close(); }
});

for (const stop of ["cancel", "deadline"] as const) test(`held uncancellable auth ${stop} returns unavailable, never sends late, and disposal joins actual settlement`, async () => {
  const http = await server(() => assert.fail("late auth send")), f = await fixture(http.url), issued = gate(), release = gate();
  try {
    let expire: () => void = () => assert.fail("deadline not scheduled");
    const { access, scoped } = await f.attach({ embeddingDependencies: { ...f.dependencies,
      scheduleDeadline(callback, ms) { assert.equal(ms, 30000); expire = callback; return () => {}; } } });
    f.f.api.runtime.modelAuth.resolveApiKeyForProvider = async () => { issued.release(); await release.promise; return syntheticAuth; };
    const controller = new AbortController(), pending = scoped.embedQuery({ text: "held auth", signal: controller.signal });
    await issued.promise;
    if (stop === "cancel") controller.abort(); else expire();
    assert.deepEqual(await pending, { status: "unavailable", code: stop === "cancel" ? "cancelled" : "deadline" });
    let disposed = false; const disposing = access.dispose().then(() => { disposed = true; });
    await Promise.resolve(); assert.equal(disposed, false);
    release.release(); await disposing; assert.equal(disposed, true);
    assert.equal(http.requests.length, 0); assert.equal(f.markerLoads(), 0);
  } finally { release.release(); await f.close(); await http.close(); }
});

test("caller inputs stay owned through held auth; current config/storage/retirement are rechecked before HTTP", async () => {
  const http = await server((_req, res, body) => { res.end(JSON.stringify(reply(body))); }), f = await fixture(http.url);
  try {
    for (const mode of ["mutation", "config", "storage", "retire"] as const) {
      const entered = gate(), release = gate();
      const { access, scoped } = await f.attach();
      f.f.api.runtime.modelAuth.resolveApiKeyForProvider = async () => { entered.release(); await release.promise; return syntheticAuth; };
      const request = { recordIds: ["one"], upperRevision: null };
      const pending = scoped.embedRecords(request); await entered.promise;
      request.recordIds[0] = "two";
      if (mode === "config") f.f.cfg.plugins.entries["observational-memory"].config.embeddings.model = "changed";
      if (mode === "storage") {
        const { chmod } = await import("node:fs/promises"); await chmod(f.databasePath, 0o644);
      }
      if (mode === "retire") assert.equal((await f.store.retireLocator({ databasePath: f.databasePath, locator: f.locator })).status, "ok");
      release.release(); const result = await pending;
      if (mode === "mutation") { assert.equal(result.status, "ok"); if (result.status === "ok") assert.equal(result.vectors[0].id, "one"); }
      else assert.notEqual(result.status, "ok");
      await access.dispose();
      if (mode === "config") f.f.cfg.plugins.entries["observational-memory"].config.embeddings.model = "fixture-model";
      if (mode === "storage") { const { chmod } = await import("node:fs/promises"); await chmod(f.databasePath, 0o600); }
    }
    assert.equal(http.requests.length, 1);
  } finally { await f.close(); await http.close(); }
});

test("HTTP redirect is not followed; malformed/index/model/dimension/nonfinite and streamed oversize responses refuse the whole batch", async () => {
  let kind = "redirect";
  const http = await server((req, res, body) => {
    if (req.url !== "/v1/embeddings") assert.fail("redirect forwarded credentials");
    if (kind === "redirect") { res.writeHead(307, { location: "/forwarded" }); res.end(); return; }
    const value = reply(body);
    if (kind === "model") value.model = "wrong";
    if (kind === "partial") value.data.pop();
    if (kind === "duplicate") value.data[1].index = value.data[0].index;
    if (kind === "extra") value.data.push({ index: 2, embedding: [0, 0] });
    if (kind === "index") value.data[0].index = -1;
    if (kind === "dimension") value.data[0].embedding = [1];
    if (kind === "nonfinite") { res.end('{"model":"fixture-model","data":[{"index":0,"embedding":[1e400,0]},{"index":1,"embedding":[0,0]}]}'); return; }
    if (kind === "oversize") { res.write(" ".repeat(EMBEDDING_LIMITS.responseBytes)); res.end(" "); return; }
    res.end(kind === "malformed" ? "not json" : JSON.stringify(value));
  });
  const f = await fixture(http.url);
  try {
    const { scoped } = await f.attach();
    for (kind of ["redirect", "malformed", "model", "partial", "duplicate", "extra", "index", "dimension", "nonfinite", "oversize"]) {
      assert.deepEqual(await scoped.embedRecords({ recordIds: ["one", "two"], upperRevision: null }), { status: "unavailable", code: kind === "redirect" ? "http_error" : kind === "oversize" ? "response_too_large" : "invalid_response" }, kind);
    }
    assert.equal(http.requests.length, 10); assert.ok(http.requests.every(r => r.url === "/v1/embeddings"));
  } finally { await f.close(); await http.close(); }
});

test("closing authority aborts issued HTTP and withholds a late response while disposal joins the effect", async () => {
  const issued = gate(), release = gate();
  const http = await server(async (_req, res, body) => { res.writeHead(200, { "content-type": "application/json" }); res.flushHeaders(); issued.release(); await release.promise; res.end(JSON.stringify(reply(body))); });
  const f = await fixture(http.url);
  try {
    const { access, scoped } = await f.attach();
    const pending = scoped.embedQuery({ text: "held HTTP" }); await issued.promise;
    access.close(); assert.deepEqual(await pending, { status: "unavailable", code: "cancelled" });
    await access.dispose(); assert.equal(http.requests.length, 1);
  } finally { release.release(); await f.close(); await http.close(); }
});
