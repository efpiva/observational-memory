import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { parseOmConfig } from "../config.ts";
import type { MemoryRecord } from "@efpiva/observational-memory/runtime-store";
import { actualStore, captureFixture, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import type { SessionAccess, SessionAccessOptions } from "./session-access.ts";
import type { EmbeddingDependencies } from "./embeddings.ts";

export const config = (baseUrl: string) => ({ protocol: "openai-compatible", provider: "synthetic", baseUrl, model: "fixture-model", profileVersion: "space-1", dimensions: 2, auth: "host-api-key" } as const);
export const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
export const syntheticAuth = { mode: "api-key", apiKey: "synthetic-fixture-key" };
export async function server(handler: (request: IncomingMessage, response: ServerResponse, body: string) => unknown) {
  const requests: { url: string | undefined; body: string; auth: string | undefined }[] = [];
  const http = createServer(async (req, res) => {
    const chunks: Buffer[] = []; for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const body = Buffer.concat(chunks).toString("utf8"); requests.push({ url: req.url, body, auth: req.headers.authorization });
    try { await handler(req, res, body); } catch { res.destroy(); }
  });
  await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
  const address = http.address(); assert.ok(address && typeof address !== "string");
  return { url: `http://127.0.0.1:${address.port}/v1/`, requests,
    async close() { http.closeAllConnections(); await new Promise<void>(resolve => http.close(() => resolve())); } };
}
export function reply(body: string) {
  const input = JSON.parse(body).input;
  return { model: "fixture-model", data: input.map((_: unknown, i: number) => ({ index: i, embedding: [i + 0.25, i + 0.5] })).reverse() };
}
export async function fixture(baseUrl: string, restricted = false) {
  const f = await captureFixture(), store = actualStore();
  const consumer = f.consumer(); await consumer.commitTurn(f.turn()); await consumer.dispose();
  const original = await createSessionAccess(activation, { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
  assert.equal(original.status, "attached"); if (original.status !== "attached") assert.fail();
  const access = original.binding, scope = (await access.discoverScopes())[0], input = await access.forScope(scope).prepareObserver(); assert.ok(input);
  const label = restricted ? { kind: "classified" as const, catalogId: "restricted", labelIds: ["private"], basis: "inherited" as const, explanation: null } : { kind: "not_configured" as const };
  const records: MemoryRecord[] = ["one", "two"].map((id, i) => ({ id, text: `Verified ${i}: é \"quoted\"\ntext`,
    metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: label, admittedClassification: label, policyRevision: "fixture", explanation: null },
    derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }));
  assert.equal((await store.commitObserver({ databasePath: access.identity.databasePath, scope, input, batchId: "embedding-records", records })).status, "ok");
  const databasePath = access.identity.databasePath, locator = access.locator;
  await access.dispose();
  f.cfg.plugins.entries["observational-memory"].config.embeddings = config(baseUrl);
  let authCalls = 0, markerLoads = 0;
  f.api.runtime.agent.resolveAgentWorkspaceDir = function(cfg: unknown, agentId: string) { assert.equal(this, f.api.runtime.agent); assert.equal(cfg, f.cfg); assert.equal(agentId, "main"); return f.root; };
  f.api.runtime.modelAuth.resolveApiKeyForProvider = async function(args: any) {
    assert.equal(this, f.api.runtime.modelAuth); assert.deepEqual(Object.keys(args).sort(), ["cfg", "provider", "workspaceDir"]);
    assert.equal(args.cfg, f.cfg); assert.equal(args.provider, "synthetic"); assert.equal(args.workspaceDir, f.root); authCalls++; return syntheticAuth;
  };
  const dependencies: EmbeddingDependencies = { async loadMarkerPredicate() { markerLoads++; return key => key === "synthetic-marker"; } };
  const bindings: SessionAccess[] = [];
  async function attach(overrides: Partial<SessionAccessOptions> = {}) {
    const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); assert.equal(parsed.status, "enabled"); if (parsed.status !== "enabled") assert.fail();
    const result = await createSessionAccess(activation, { host: f.host, config: parsed.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store, embeddingDependencies: dependencies, ...overrides });
    assert.equal(result.status, "attached"); if (result.status !== "attached") assert.fail();
    bindings.push(result.binding);
    return { access: result.binding, scoped: result.binding.forScope((await result.binding.discoverScopes())[0]) };
  }
  return { f, store, scope, records, databasePath, locator, dependencies, attach, authCalls: () => authCalls, markerLoads: () => markerLoads,
    async close() { for (const binding of bindings) await binding.dispose(); await f.clean(); } };
}
