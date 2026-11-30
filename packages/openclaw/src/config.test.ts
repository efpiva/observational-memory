import assert from "node:assert/strict";
import { test } from "node:test";
import { omConfigSchema, parseOmConfig } from "./config.ts";
import type { OmConfig } from "./config.ts";

const worker = () => ({ agentId: "om-worker", sourceAgentIds: ["main", "source_2"] });
const profile = () => ({
  protocol: "openai-compatible", provider: "configured-provider", baseUrl: "https://EXAMPLE.com:443/prefix/v1/",
  model: "embedding-model", profileVersion: "v1", dimensions: 1536, auth: "host-api-key",
});
function valid(input: unknown, status: "enabled" | "disabled" = "enabled"): OmConfig {
  const result = parseOmConfig(input);
  assert.equal(result.status, status);
  return result.config;
}
function refused(input: unknown): void {
  assert.deepEqual(parseOmConfig(input), { status: "invalid", code: "INVALID_OM_CONFIG" });
}

test("disabled by default; enablement requires explicit dedicated delegation, not guessed authority", () => {
  for (const input of [undefined, {}, { enabled: false }, { enabled: undefined }]) {
    const config = valid(input, "disabled");
    assert.equal(config.worker, null);
    assert.equal(config.embeddings, null);
    assert.deepEqual(config.backfill, { enabled: false, eligibility: "retained_history_acceptance_unknown", lookbackDays: null });
    assert.deepEqual(config.observer, { model: null, instructions: "", batchMaxTokens: 12000 });
    assert.deepEqual(config.reflector, { model: null, instructions: "" });
    assert.deepEqual(config.observationMaintenance, config.reflector);
    assert.deepEqual(config.reflectionMaintenance, config.reflector);
    assert.deepEqual(config.memory, { pressureTokens: 12000, targetTokens: 8000 });
    assert.deepEqual(config.context, { recentTokens: 8000 });
    assert.deepEqual(config.work, { maxWorkers: 4, maxModelTurns: 16 });
    assert.deepEqual(config.maintenance, { search: { maxCalls: 4, maxResults: 20 } });
    assert.deepEqual(config.provenance, { maxNodes: 32, maxDepth: 4, maxTokens: 4000 });
    assert.deepEqual(config.telemetry, { enabled: false });
  }
  refused({ enabled: true });
  const config = valid({ enabled: true, worker: worker() });
  assert.deepEqual(config.worker, worker());
  assert.equal(config.observer.model, null);
  valid({ worker: worker(), reflector: { model: "host/model" } }, "disabled");
  for (const bad of [null, "true", 1]) refused({ enabled: bad });
});

test("owned deeply frozen snapshot preserves configured capacity and literal instructions", () => {
  const input = {
    enabled: true, worker: worker(), work: { maxWorkers: 12, maxModelTurns: 40 },
    observer: { model: "authorized-source/model", instructions: "  literal\n\t🧠  ", batchMaxTokens: 20000 },
    reflector: { model: null, instructions: "reflect" },
    observationMaintenance: { instructions: "maintain observations" },
    reflectionMaintenance: { model: "provider/model" },
    memory: { pressureTokens: 20000, targetTokens: 15000 }, context: { recentTokens: 9000 },
    maintenance: { search: { maxCalls: 8, maxResults: 30 } },
    provenance: { maxNodes: 64, maxDepth: 8, maxTokens: 9000 }, telemetry: { enabled: true },
  };
  const config = valid(input);
  assert.deepEqual(config.work, input.work);
  assert.deepEqual(config.observer, input.observer);
  assert.deepEqual(config.memory, input.memory);
  assert.deepEqual(config.context, input.context);
  assert.deepEqual(config.maintenance, input.maintenance);
  assert.deepEqual(config.provenance, input.provenance);
  assert.deepEqual(config.telemetry, input.telemetry);
  function frozen(value: unknown): void {
    if (value && typeof value === "object") {
      assert.ok(Object.isFrozen(value));
      Object.values(value).forEach(frozen);
    }
  }
  frozen(config);
  assert.ok(!Object.isFrozen(input));
  assert.ok(!Object.isFrozen(input.worker));
  input.worker.sourceAgentIds.push("later");
  input.observer.instructions = "changed";
  assert.deepEqual(config.worker?.sourceAgentIds, ["main", "source_2"]);
  assert.equal(config.observer.instructions, "  literal\n\t🧠  ");
});

test("delegation IDs must be native-style, bounded, distinct and dedicated", () => {
  for (const agentId of ["Upper", "-first", "has space", "", "x".repeat(65), "main", "source_2", 12, null]) {
    refused({ enabled: true, worker: { ...worker(), agentId } });
  }
  for (const sourceAgentIds of [[], ["main", "main"], ["om-worker"], ["Bad"], [undefined], new Array(1), "main",
    Array.from({ length: 129 }, (_, n) => `source-${n}`)]) {
    refused({ worker: { ...worker(), sourceAgentIds } });
  }
  valid({ enabled: true, worker: { agentId: "x".repeat(64), sourceAgentIds: Array.from({ length: 128 }, (_, n) => `source-${n}`) } });
});

test("backfill enablement is strictly opt-in with identical default/false normalized fingerprints", () => {
  const base = { enabled: true, worker: worker() }, defaults = valid(base);
  for (const backfill of [undefined, {}, { enabled: undefined }, { enabled: false }]) {
    const config = valid({ ...base, backfill });
    assert.deepEqual(config, defaults);
    assert.equal(JSON.stringify(config), JSON.stringify(defaults));
    assert.equal(config.backfill.enabled, false);
  }
  const config = valid({ ...base, backfill: { enabled: true, eligibility: "retained_history_acceptance_unknown", lookbackDays: 0.25 } });
  assert.deepEqual(config.backfill, { enabled: true, eligibility: "retained_history_acceptance_unknown", lookbackDays: 0.25 });
  assert.notEqual(JSON.stringify(config), JSON.stringify(defaults));
  assert.ok(Object.isFrozen(config.backfill));
  assert.equal(valid({ backfill: { enabled: true } }, "disabled").backfill.enabled, true);
  assert.equal(valid({ enabled: false, backfill: { enabled: true } }, "disabled").worker, null);
  refused({ enabled: true, backfill: { enabled: true } }); // Parent enablement still requires dedicated delegation.
  for (const enabled of [null, "true", "false", 0, 1, {}, [], () => true]) refused({ backfill: { enabled } });
  let calls = 0;
  refused({ backfill: Object.defineProperty({}, "enabled", { enumerable: true, get() { calls++; return true; } }) });
  assert.equal(calls, 0);
});

test("backfill is explicit acceptance-unknown policy with nullable safe lookback arithmetic", () => {
  const base = { enabled: true, worker: worker() };
  assert.equal(valid({ ...base, backfill: { lookbackDays: 0.25 } }).backfill.lookbackDays, 0.25);
  assert.equal(valid({ ...base, backfill: { lookbackDays: 4000 } }).backfill.lookbackDays, 4000);
  assert.equal(valid({ ...base, backfill: { lookbackDays: Number.MAX_SAFE_INTEGER / 86_400_000 } }).backfill.lookbackDays,
    Number.MAX_SAFE_INTEGER / 86_400_000);
  assert.equal(valid({ ...base, backfill: { eligibility: "retained_history_acceptance_unknown", lookbackDays: undefined } }).backfill.lookbackDays, null);
  for (const value of [0, -1, Infinity, NaN, "1", Number.MAX_SAFE_INTEGER]) refused({ backfill: { lookbackDays: value } });
  refused({ backfill: { eligibility: "accepted" } });
});

test("positive safe budgets refuse coercion and invalid target relationships", () => {
  for (const bad of [0, -1, 0.5, Infinity, NaN, "4", null, Number.MAX_SAFE_INTEGER + 1]) {
    for (const input of [
      { observer: { batchMaxTokens: bad } }, { work: { maxWorkers: bad } }, { work: { maxModelTurns: bad } },
      { context: { recentTokens: bad } }, { memory: { pressureTokens: bad } }, { memory: { targetTokens: bad } },
      { maintenance: { search: { maxCalls: bad } } }, { maintenance: { search: { maxResults: bad } } },
      { provenance: { maxNodes: bad } }, { provenance: { maxDepth: bad } }, { provenance: { maxTokens: bad } },
    ]) refused(input);
  }
  refused({ memory: { pressureTokens: 1 } });
  refused({ memory: { pressureTokens: 100, targetTokens: 101 } });
  valid({ memory: { pressureTokens: 1, targetTokens: 1 }, work: { maxWorkers: Number.MAX_SAFE_INTEGER } }, "disabled");
});

test("embedding profile is either absent or complete, explicit and secret-free", () => {
  assert.equal(valid({ embeddings: null }, "disabled").embeddings, null);
  const config = valid({ enabled: true, worker: worker(), embeddings: profile() });
  assert.deepEqual(config.embeddings, { ...profile(), baseUrl: "https://example.com/prefix/v1/" });
  assert.equal(config.observer.model, null);
  for (const key of Object.keys(profile())) {
    const incomplete: Record<string, unknown> = profile(); delete incomplete[key];
    refused({ embeddings: incomplete });
  }
  for (const patch of [{ auth: "none" }, { protocol: "other" }, { dimensions: 0 }, { provider: " " },
    { model: "x".repeat(1025) }, { profileVersion: null }, { apiKey: "DO_NOT_ECHO" }, { headers: {} }]) {
    refused({ embeddings: { ...profile(), ...patch } });
  }
});

test("endpoint policy accepts HTTPS and literal local HTTP without inventing endpoint prefixes", () => {
  for (const baseUrl of ["http://localhost:9000/v1", "http://127.0.0.1:8080/api/", "http://[::1]:8000/prefix", "https://example.com"]) {
    assert.equal(valid({ embeddings: { ...profile(), baseUrl } }, "disabled").embeddings?.baseUrl, new URL(baseUrl).href);
  }
  for (const baseUrl of ["http://example.com/v1", "http://127.1/v1", "http://2130706433/v1", "http://127.0.0.2/v1",
    "http://localhost.example.com", "http://[::ffff:127.0.0.1]/", "https://user:secret@example.com", "https://@example.com",
    "https://example.com?", "https://example.com#", "https://example.com/?key=secret", "ftp://example.com", "not a URL",
    " https://example.com", "https://example.com\n", "https://example.com\\v1", "https://example.com\0", `https://example.com/${"é".repeat(1500)}`, "https:///example.com", "https://"])
    refused({ embeddings: { ...profile(), baseUrl } });
});

test("unknown and sensitive settings refuse even while disabled and when explicitly undefined", () => {
  for (const input of [{ apiKey: "DO_NOT_ECHO" }, { secrets: {} }, { timer: 1 }, { extra: undefined },
    { worker: { ...worker(), auth: "borrowed" } }, { backfill: { purge: true } },
    { observer: { credentials: {} } }, { reflector: { extra: 1 } }, { observationMaintenance: { extra: 1 } },
    { reflectionMaintenance: { extra: 1 } }, { memory: { retentionDays: 1 } }, { context: { extra: 1 } },
    { work: { timerMs: 1 } }, { maintenance: { timer: 1 } }, { maintenance: { search: { extra: 1 } } },
    { provenance: { extra: 1 } }, { telemetry: { exporter: "unimplemented" } }]) refused(input);
});

test("non-JSON objects and malformed strings fail without invoking caller hooks", () => {
  let calls = 0;
  const getter = Object.defineProperty({}, "enabled", { enumerable: true, get() { calls++; return true; } });
  const proxy = new Proxy({}, { ownKeys() { calls++; return []; } });
  const cyclic: Record<string, unknown> = {}; cyclic.observer = cyclic;
  for (const input of [null, [], 1, "{}", () => ({}), Symbol(), 1n, new Date(), getter, proxy, cyclic,
    { enabled: () => true }, { enabled: Symbol() }, { enabled: 1n }, { [Symbol()]: 1 },
    Object.defineProperty({}, "enabled", { value: false }),
    { observer: [] }, { telemetry: { enabled: null } }, { observer: { model: "\ud800" } },
    { observer: { instructions: "\udc00" } }, { observer: { model: " " } }, { observer: { instructions: "🧠".repeat(2049) } },
    { reflector: { model: "x".repeat(1025) } }, { worker: null }, { backfill: null }]) refused(input);
  assert.equal(calls, 0);
});

test("UTF8 field bounds and 128KiB supplied JSON size bound include escaping", () => {
  valid({ observer: { instructions: "🧠".repeat(2048), model: "x".repeat(1024) } }, "disabled");
  const instructions = "\0".repeat(8192);
  const stages = { observer: { instructions }, reflector: { instructions }, observationMaintenance: { instructions } };
  refused(stages); // Three individually valid fields exceed 128KiB after JSON escaping.
  valid({ observer: { instructions }, reflector: { instructions } }, "disabled");
  const boundary = { observer: { instructions }, reflector: { instructions }, observationMaintenance: { instructions: "" } };
  const remaining = 128 * 1024 - Buffer.byteLength(JSON.stringify(boundary));
  boundary.observationMaintenance.instructions = "\0".repeat(Math.floor(remaining / 6)) + "x".repeat(remaining % 6);
  assert.equal(Buffer.byteLength(JSON.stringify(boundary)), 128 * 1024);
  valid(boundary, "disabled");
  boundary.observationMaintenance.instructions += "x";
  refused(boundary);
});

test("exported schema declares closed structure, defaults and explicit embedding profile", () => {
  assert.equal(omConfigSchema.additionalProperties, false);
  assert.equal(omConfigSchema.properties.enabled.default, false);
  assert.deepEqual(omConfigSchema.properties.backfill.properties.enabled, { type: "boolean", default: false });
  assert.equal(omConfigSchema.properties.work.properties.maxWorkers.default, 4);
  assert.equal(omConfigSchema.properties.worker.properties.sourceAgentIds.maxItems, 128);
  const embeddingSchema = omConfigSchema.properties.embeddings.anyOf[1];
  assert.ok("required" in embeddingSchema && embeddingSchema.required?.includes("auth"));
  assert.ok(Object.isFrozen(omConfigSchema));
});
