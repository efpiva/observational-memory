import assert from "node:assert/strict";
import { test } from "node:test";
import { createResponsesEvidence, verifyResponsesReceipt, configuredResponsesRoute } from "./responses-evidence.ts";
import type { PreparedInputReceipt } from "./worker-input.ts";
const identity = { agentId: "worker", runId: "run", sessionId: "requested", sessionKey: "key" };
const route = { provider: "synthetic", model: "model" };
const prepared = { version: 1, profile: "openclaw-2026.11.5-llm-input-v1", ...identity,
  requestedSessionId: identity.sessionId, ...route, budget: { contextTokenBudget: 32768 } } as unknown as PreparedInputReceipt;
const event = (callId: string) => ({ callId, ...route, api: "openai-responses", contextTokenBudget: 32768 });
const native = (assistantTurns: number) => ({ meta: { agentMeta: { assistantTurns } } });
test("nonempty sequential Responses pairs bind fixed route, native turns, callbacks and prepared input with digest-only evidence", () => {
  const c = createResponsesEvidence(identity, route, 2);
  for (const id of ["first-secret", "followup-secret"]) { c.model(event(id),false); c.model({ ...event(id),outcome: "completed" },true); }
  const receipt = c.finish(native(2),prepared,2);
  assert.equal(receipt.calls,2); assert.ok(verifyResponsesReceipt(receipt,prepared)); assert.ok(Object.isFrozen(receipt));
  assert.ok(!JSON.stringify(receipt).includes("secret"));
  const installed: PreparedInputReceipt = { ...prepared, profile: "openclaw-2026.11.5-installed-observer-input-v1" };
  const installedReceipt = c.finish(native(2), installed, 2);
  assert.equal(verifyResponsesReceipt(installedReceipt, installed), false, "legacy consumers cannot accept an installed receipt");
  assert.equal(verifyResponsesReceipt(installedReceipt, installed, installed.profile), true);
  assert.equal(verifyResponsesReceipt({ ...installedReceipt, runId: "foreign" }, installed, installed.profile), false);
  assert.equal(verifyResponsesReceipt(receipt, prepared, installed.profile), false);
  for (const patch of [{ profile: "openclaw-2026.11.5-standard-http-strict40-v1" }, { provider: "other" }, { runId: "foreign" }, { calls: 0 }, { evidenceDigest: "invalid" }]) {
    assert.equal(verifyResponsesReceipt({ ...receipt,...patch },prepared),false);
  }
  assert.throws(() => c.finish(native(3),prepared,2)); assert.throws(() => c.finish(native(2),prepared,1));
  assert.throws(() => c.finish(native(2),{ ...prepared,sessionKey: "foreign" },2));
});
test("missing APIs, Completions, mixed/wrong routes, unmatched/duplicate IDs, incomplete pairs and caps refuse", () => {
  for (const patch of [{ api: undefined },{ api: "openai-completions" },{ provider: "other" },{ model: "other" },{ contextTokenBudget: undefined }]) {
    const c = createResponsesEvidence(identity,route,2); assert.throws(() => c.model({ ...event("one"),...patch },false));
  }
  const c = createResponsesEvidence(identity,route,2);
  assert.throws(() => c.finish(native(1),prepared,1)); assert.throws(() => c.model({ ...event("one"),outcome: "completed" },true));
  c.model(event("one"),false);
  assert.throws(() => c.model(event("two"),false)); assert.throws(() => c.finish(native(1),prepared,1));
  assert.throws(() => c.model({ ...event("two"),outcome: "completed" },true));
  assert.throws(() => c.model({ ...event("one"),outcome: "failed" },true));
  c.model({ ...event("one"),outcome: "completed" },true);
  assert.throws(() => c.model(event("one"),false));
  assert.throws(() => c.model({ ...event("two"),api: "openai-completions" },false));
  assert.throws(() => c.model({ ...event("two"),contextTokenBudget: 32000 },false));
  c.model(event("two"),false); c.model({ ...event("two"),outcome: "completed" },true);
  assert.throws(() => c.model(event("three"),false));
});
test("configured API checking uses only literal matched overrides, not provider-name inference or unrelated API fields", () => {
  assert.equal(configuredResponsesRoute({},route),true);
  const config = (api: unknown, models: unknown[] = []) => ({ models: { providers: { synthetic: { api, models } } } });
  assert.equal(configuredResponsesRoute(config(undefined),route),true);
  assert.equal(configuredResponsesRoute(config("openai-responses"),route),true);
  assert.equal(configuredResponsesRoute(config("openai-completions"),route),false);
  assert.equal(configuredResponsesRoute(config("openai-completions",[{ id: "model",api: "openai-responses" }]),route),true);
  assert.equal(configuredResponsesRoute(config("openai-responses",[{ id: "model",api: "openai-completions" }]),route),false);
  assert.equal(configuredResponsesRoute(config(undefined,[{ id: "unrelated",get api() { return assert.fail("unrelated API read"); } }]),route),true);
});
