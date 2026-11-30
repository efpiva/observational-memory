import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import type { DiscoverScopesRequest, RuntimeScope } from "./runtime-store.ts";

const locator = { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
const scope: RuntimeScope = { ...locator, persistenceDomain: "domain", lineageId: "lineage", nativeGeneration: "a", pluginScopeEpoch: "epoch" };
const request: DiscoverScopesRequest = { databasePath: "/tmp/protected.sqlite", locator, maxScopes: 64, maxBytes: 1048576 };
const entry = { scope, checkpoint: { start: "9007199254740993", current: "9223372036854775807" } };
const result = { status: "found", scopes: [entry, { scope: { ...scope, nativeGeneration: null }, checkpoint: { start: "0", current: "0" } }] };
const reply = { wireVersion: 3, status: "ok", operation: "discover_scopes", locator, result };
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
const fake = (value: unknown) => createRuntimeStore(() => JSON.stringify(value));

test("discovery copies owned locator/limits before await and preserves ordered full scopes, explicit nulls and decimal checkpoints", async () => {
  const input = structuredClone(request); let wire: any;
  let release!: (v: string) => void;
  const pending = createRuntimeStore(json => { wire = JSON.parse(json); return new Promise<string>(resolve => { release = resolve; }); }).discoverScopes(input);
  input.locator.sessionId = "mutated"; input.maxScopes = 1; input.maxBytes = 1; input.databasePath = "/wrong";
  assert.deepEqual(wire, { wireVersion: 3, databasePath: request.databasePath, command: { operation: "discover_scopes", locator, maxScopes: 64, maxBytes: 1048576 } });
  release(JSON.stringify(reply));
  assert.deepEqual(await pending, { wireVersion: 3, status: "ok", locator, result });
  assert.deepEqual(await fake({ ...reply, result: { status: "not_found" } }).discoverScopes(request), { wireVersion: 3, status: "ok", locator, result: { status: "not_found" } });
});

test("discovery rejects unowned or invalid inputs before invoking native work", async () => {
  let called = false;
  const store = createRuntimeStore(() => { called = true; throw Error("must not run"); });
  const getter = { ...request, get locator() { called = true; return locator; } };
  const proxy = new Proxy(request, { ownKeys() { called = true; return []; } });
  for (const input of [getter, proxy, { ...request, extra: true }, { ...request, locator: { ...locator, extra: true } },
    { ...request, locator: { ...locator, sessionId: "\ud800" } }, { ...request, databasePath: "relative" },
    ...[0, 65, 1.5, "1"].map(maxScopes => ({ ...request, maxScopes })),
    ...[0, 1048577, NaN].map(maxBytes => ({ ...request, maxBytes }))]) {
    assert.deepEqual(await store.discoverScopes(input as DiscoverScopesRequest), error("INVALID_REQUEST"));
  }
  assert.equal(called, false);
});

test("discovery replies are exact-locator, operation, full-shape, order and complete-bound correlated", async () => {
  const mutations: ((v: any) => void)[] = [
    v => { v.operation = "acquire"; }, v => { v.wireVersion = 1; }, v => { v.scope = scope; },
    v => { v.locator.extra = true; }, v => { v.result.extra = true; }, v => { v.result.hasMore = true; },
    v => { v.result.status = "partial"; }, v => { v.result.scopes = []; }, v => { v.result.scopes.reverse(); },
    v => { v.result.scopes[1] = v.result.scopes[0]; }, v => { delete v.result.scopes[1].scope.nativeGeneration; },
    v => { v.result.scopes[0].scope.extra = true; }, v => { v.result.scopes[0].scope.lineageId = ""; },
    v => { v.result.scopes[0].checkpoint.start = 0; }, v => { v.result.scopes[0].checkpoint.start = "01"; },
    v => { v.result.scopes[0].checkpoint.current = "9223372036854775808"; },
    v => { v.result.scopes[0].checkpoint.current = "0"; }, v => { v.result.scopes[0].checkpoint.extra = true; },
  ];
  for (const key of Object.keys(locator)) {
    mutations.push(v => { v.locator[key] = "other"; });
    mutations.push(v => { v.result.scopes[0].scope[key] = "other"; });
  }
  for (const mutate of mutations) {
    const value = structuredClone(reply); mutate(value);
    assert.deepEqual(await fake(value).discoverScopes(request), error("INVALID_REPLY"));
  }
  for (const value of [{ ...reply, result: { status: "not_found", scopes: [] } }, { ...reply, result: { status: "found" } }, { ...reply, outcome: "found" }]) {
    assert.deepEqual(await fake(value).discoverScopes(request), error("INVALID_REPLY"));
  }
  assert.deepEqual(await fake(reply).discoverScopes({ ...request, maxScopes: 1 }), error("INVALID_REPLY"));
  assert.deepEqual(await fake(reply).discoverScopes({ ...request, maxBytes: 1 }), error("INVALID_REPLY"));
  // Match canonical core JSON byte accounting, including numeric checkpoints.
  const coreScope = (s: RuntimeScope) => ({ host_namespace: s.hostNamespace, persistence_domain: s.persistenceDomain, agent_id: s.agentId, native_store_id: s.nativeStoreId, session_key: s.sessionKey, session_id: s.sessionId, lineage_id: s.lineageId, native_generation: s.nativeGeneration, plugin_scope_epoch: s.pluginScopeEpoch });
  const bytes = Buffer.byteLength(JSON.stringify({ status: "found", scopes: result.scopes.map(s => ({ scope: coreScope(s.scope), checkpoint: s.checkpoint })) })) - 4 * result.scopes.length;
  assert.equal((await fake(reply).discoverScopes({ ...request, maxBytes: bytes })).status, "ok");
  assert.deepEqual(await fake(reply).discoverScopes({ ...request, maxBytes: bytes - 1 }), error("INVALID_REPLY"));
});

test("discovery uses fixed failures without leaking transport details", async () => {
  for (const value of ["{", JSON.stringify(error("private SQL")), JSON.stringify(error("INVALID_REPLY"))]) {
    assert.deepEqual(await createRuntimeStore(() => value).discoverScopes(request), error("INVALID_REPLY"));
  }
  assert.deepEqual(await fake(error("RETIRED_SCOPE")).discoverScopes(request), error("RETIRED_SCOPE"));
  assert.deepEqual(await createRuntimeStore(() => { throw Error("private SQL"); }).discoverScopes(request), error("NATIVE_FAILURE"));
});
