import assert from "node:assert/strict";
import { test } from "node:test";
import { createMaintenanceInputLedger, MAINTENANCE_INPUT_LIMITS } from "./maintenance-worker-input.ts";
import { observePreparedInput, inputHash } from "./worker-input.ts";
import type { PreparedInputReceipt } from "./worker-input.ts";
import { createResponsesEvidence } from "./responses-evidence.ts";

function fixture(budget = 32768,body = "initial body",options: { prefix?: string; order?: "initial-first" | "user-first" | "manual" } = {}) {
  const schema = { type: "object",properties: { query: { type: "string",minLength: 1,maxLength: 4096 } },required: ["query"],additionalProperties: false };
  const candidate = { body,systemPrompt: "system",promptVersion: "synthetic",inputInventory: [],tools: ["search_memory","read_memory","validate_observation_maintenance","record_observation_maintenance"].map(name => ({ name,inputSchema: schema,description: "fixed" })) };
  const event = { runId: "run",sessionId: "session",provider: "synthetic",model: "model",systemPrompt: "system",prompt: (options.prefix ?? "") + candidate.body,historyMessages: [],imagesCount: 0,tools: candidate.tools.map(t => ({ name: t.name,parameters: t.inputSchema })) };
  const observed = observePreparedInput(event,candidate), ledger = createMaintenanceInputLedger({ ...candidate,maxTurns: 64 });
  const user = (value = body) => ledger.message({ message: { role: "user",content: [{ type: "text",text: value }] } });
  const initial = () => ledger.initial(event,observed);
  if (options.order !== "manual") {
    if (options.order === "initial-first") { initial(); user(); }
    else { user(); initial(); }
  }
  let turns = 0;
  const evidence = createResponsesEvidence({ agentId: "worker", runId: "run", sessionId: "session", sessionKey: "worker-key" }, { provider: "synthetic", model: "model" }, 64);
  function model(end: boolean,changes = {}) {
    const event = { callId: `call-${turns}`,provider: "synthetic",model: "model",api: "openai-responses",contextTokenBudget: budget,...(end ? { outcome: "completed" } : {}),...changes };
    evidence.model(event,end); ledger.model(event,end);
  }
  function assistant(content: unknown[],usageChange = {}) {
    turns++; model(false); model(true);
    const stopReason = content.some((b: any) => b.type === "toolCall") ? "toolUse" : "stop";
    ledger.message({ message: { role: "assistant",content,provider: "synthetic",model: "model",api: "openai-responses",stopReason,
      diagnostics: [{ type: "openai_responses_terminal", timestamp: 1, details: { eventType: "response.completed", stopReason, endTurn: "absent" } }],
      usage: { input: 80,output: 20,cacheRead: 20,cacheWrite: 0,totalTokens: 120,usageReport: { state: "available" },contextUsage: { state: "available",promptTokens: 100,totalTokens: 120 },cacheTelemetry: { state: "unavailable" },...usageChange } } });
  }
  function call(id: string,text: string) {
    const args = { query: "query" };
    assistant([{ type: "text",text: "generated prose" },{ type: "toolCall",id,name: "search_memory",arguments: args }]);
    ledger.claim(id,"search_memory",args); ledger.deliver(id,"search_memory",text);
    ledger.message({ message: { role: "toolResult",toolCallId: id,toolName: "search_memory",content: [{ type: "text",text }],isError: false } });
  }
  function finish(changes: Partial<PreparedInputReceipt> = {}) {
    const prepared: PreparedInputReceipt = { ...observed,version: 1,profile: "openclaw-2026.11.5-llm-input-v1",promptVersion: "synthetic",agentId: "worker",runId: "run",requestedSessionId: "session",effectiveSessionId: "effective",sessionKey: "worker-key",budget: { contextTokenBudget: budget,estimatedPromptTokens: 100 }, ...changes };
    const native = { meta: { agentMeta: { assistantTurns: turns,usage: { input: turns*80,output: turns*20,cacheRead: turns*20,cacheWrite: 0,total: turns*120,usageReport: { state: "available" } } } } };
    return ledger.finish(native,prepared,evidence.finish(native,prepared,turns));
  }
  return { ledger,assistant,call,finish,model,user,initial };
}
test("legacy ledger rejects installed maintenance profiles and substituted observed manifests", () => {
  for (const changes of [{ profile: "openclaw-2026.11.5-installed-maintenance-input-v1" as const }, { manifestHash: "0".repeat(64) }, { observationHash: "0".repeat(64) }]) {
    const f = fixture(); f.assistant([{ type: "text", text: "terminal" }]);
    assert.throws(() => f.finish(changes), /OM_UNSUPPORTED_INPUT/);
  }
});
const prefix = "[Thu 2026-11-19 23:22 PST] ";
for (const order of ["initial-first","user-first"] as const) test(`prefixed model input and exact raw body are independently charged in ${order} hook order`,() => {
  const body = "initial body", f = fixture(32768,body,{ prefix,order });
  f.assistant([{ type: "text",text: "terminal" }]);
  const receipt = f.finish(), baseline = fixture();
  baseline.assistant([{ type: "text",text: "terminal" }]);
  const plain = baseline.finish();
  const raw = receipt.observations.filter(o => o.kind === "user-observation");
  assert.deepEqual(raw,[{ kind: "user-observation",bytes: Buffer.byteLength(JSON.stringify({ content: body })),digest: inputHash(JSON.stringify({ content: body })) }]);
  assert.equal(receipt.initialBytes,plain.initialBytes + Buffer.byteLength(prefix));
  assert.equal(receipt.initialWeightedChars,plain.initialWeightedChars + prefix.length);
  assert.equal(receipt.localBytes,plain.localBytes + Buffer.byteLength(prefix));
  assert.notEqual(receipt.observations.find(o => o.kind === "initial")!.digest,plain.observations.find(o => o.kind === "initial")!.digest);
});
test("raw user observation requires exactly the body once, independent of initial hook order",() => {
  for (const order of ["initial-first","user-first"] as const) {
    for (const raw of ["initial body changed",prefix + "initial body","unrelated initial body","unrelated"]) {
      const f = fixture(32768,"initial body",{ prefix,order: "manual" });
      if (order === "initial-first") f.initial();
      assert.throws(() => f.user(raw),/OM_UNSUPPORTED_INPUT/);
    }
    const duplicate = fixture(32768,"initial body",{ prefix,order });
    assert.throws(() => duplicate.user(),/OM_UNSUPPORTED_INPUT/);
  }
  const missingRaw = fixture(32768,"initial body",{ prefix,order: "manual" }); missingRaw.initial();
  assert.throws(() => missingRaw.model(false),/OM_UNSUPPORTED_INPUT/);
  assert.throws(() => missingRaw.finish(),/OM_UNSUPPORTED_INPUT/);
  const missingInitial = fixture(32768,"initial body",{ order: "manual" }); missingInitial.user();
  assert.throws(() => missingInitial.model(false),/OM_UNSUPPORTED_INPUT/);
  assert.throws(() => missingInitial.finish(),/OM_UNSUPPORTED_INPUT/);
});
test("maintenance assembled input still requires the pinned prefix and unchanged body",() => {
  for (const invalidPrefix of ["untrusted ","[Thu 2026-11-19 23:22 PST] changed "]) {
    assert.throws(() => fixture(32768,"initial body",{ prefix: invalidPrefix }),/OM_UNSUPPORTED_INPUT/);
  }
});
test("repeated tool text has independent nonrefunded exact UTF8 and native weighted costs; available cache telemetry is not mandatory",() => {
  const f = fixture(), value = JSON.stringify({ text: "é雪㐀𠀀".repeat(10) });
  f.call("call_raw-id-1|fc_one",value); f.assistant([{ type: "text",text: "terminal" }]); const first = f.finish();
  f.call("call_raw-id-2|fc_two",value); f.assistant([{ type: "text",text: "terminal" }]); const second = f.finish();
  assert.equal(second.toolResultBytes,2*Buffer.byteLength(value)); assert.equal(second.toolResultWeightedChars,2*first.toolResultWeightedChars);
  assert.ok(second.localBytes > first.localBytes); assert.equal(second.usage.cacheRead,80);
  assert.equal(second.observations.filter(o => o.kind === "tool-return").length,2);
  assert.equal(JSON.stringify(second).includes(value),false); assert.ok(Object.isFrozen(second.observations[0]));
});
test("individual byte/raw-weight limits and total retained representations are acceptance refusals, not shortening",() => {
  const f = fixture(); f.assistant([{ type: "toolCall",id: "call_id",name: "search_memory",arguments: { query: "query" } }]);
  assert.equal(f.ledger.fits("x".repeat(MAINTENANCE_INPUT_LIMITS.resultBytes+1)),false);
  assert.equal(f.ledger.fits("雪".repeat(4001)),false); // 16004 weighted chars exceeds native live cap.
  assert.equal(f.ledger.fits("x".repeat(15999)),true);
  f.ledger.claim("call_id","search_memory",{ query: "query" }); assert.throws(() => f.ledger.deliver("call_id","search_memory","雪".repeat(4001)));
  const small = fixture(4096);
  assert.throws(() => small.assistant([{ type: "text",text: "x".repeat(8000) }]));
  const retained = fixture(200000);
  retained.assistant([{ type: "text",text: "x".repeat(40000) }]);
  assert.throws(() => retained.assistant([{ type: "text",text: "x".repeat(30000) }]));
});
test("cumulative result UTF8 and all-representation ceilings refuse without refunds",() => {
  const f = fixture(200000), value = "x".repeat(16*1024);
  for (let i=0;i<4;i++) f.call(`call_repeat-${i}`,value);
  f.assistant([{ type: "text",text: "terminal" }]);
  assert.equal(f.finish().toolResultBytes,64*1024); assert.equal(f.ledger.fits("x"),false);
  assert.throws(() => fixture(300000,"x".repeat(400000))); // User observation plus complete initial representation exceeds 768KiB.
  const raw = fixture(4096); raw.assistant([{ type: "text",text: "bounded" }]);
  assert.equal(raw.ledger.fits("x".repeat(2100)),false); // Raw-weight2 floor is independently tighter than the live cap.
});
test("missing, unavailable, fractional, over-output and inconsistent reports cannot be replaced by aggregate success",() => {
  for (const change of [ { usageReport: { state: "unavailable" } },{ contextUsage: { state: "unavailable" } },{ input: 1.5 },{ output: 1025 },{ totalTokens: 121 },{ cacheRead: -1 },{ cacheWrite: undefined } ]) {
    const f = fixture(); assert.throws(() => f.assistant([{ type: "text",text: "complete callback" }],change));
  }
  const f = fixture(); f.assistant([{ type: "text",text: "valid first" }]);
  assert.throws(() => f.model(false,{ contextTokenBudget: undefined }));
});
test("tool pairing compares exact names/complete arguments, and full/provider Responses IDs remain injective",() => {
  const f = fixture(); f.assistant([{ type: "toolCall",id: "call_one-id|fc_one",name: "search_memory",arguments: { query: "complete" } }]);
  assert.throws(() => f.ledger.claim("call_one-id|fc_one","search_memory",{ query: "changed" }));
  assert.throws(() => f.ledger.claim("call_one-id|fc_one","read_memory",{ query: "complete" }));
  assert.throws(() => f.finish());
  for (const ids of [["call_same","call_same"],["call_same|fc_one","call_same|fc_two"],["call_"+"a".repeat(60),"call_valid"]]) {
    const c = fixture(); assert.throws(() => c.assistant(ids.map(id => ({ type: "toolCall",id,name: "search_memory",arguments: { query: "complete" } }))));
  }
});
test("signature/replay bytes and diagnostics are charged in full, not dropped to claim fit",() => {
  const baseline = fixture(); baseline.assistant([{ type: "text",text: "terminal" }]); const plain = baseline.finish();
  const f = fixture();
  f.assistant([{ type: "thinking",thinking: "",thinkingSignature: "opaque".repeat(100),
    openclawReasoningReplay: { v: 1,source: "openai-responses",provider: "synthetic",api: "openai-responses",model: "model",authProfileHash: "hash" } },
    { type: "text",text: "terminal",textSignature: '{ "v": 1, "id": "msg_terminal", "phase": "final_answer" }' }],{ reasoningTokens: 10 });
  const receipt = f.finish();
  assert.ok(receipt.retainedAssistantBytes > plain.retainedAssistantBytes + 600);
  assert.ok(receipt.estimatedInputWithReserves > plain.estimatedInputWithReserves + 150);
  assert.equal(receipt.usage.output,20); assert.ok(!JSON.stringify(receipt).includes("opaque"));
  const oversized = fixture(200000);
  assert.throws(() => oversized.assistant([{ type: "thinking",thinking: "",thinkingSignature: "x".repeat(65536) }]));
  for (const reasoningTokens of [-1,1.5,21]) {
    const invalid = fixture(); assert.throws(() => invalid.assistant([{ type: "text",text: "terminal" }],{ reasoningTokens }));
  }
});
test("paired tool results must use the full exact identity, not a provider-call prefix alias",() => {
  const f = fixture(), id = "call_one|fc_item";
  f.assistant([{ type: "toolCall",id,name: "search_memory",arguments: { query: "query" } }]);
  f.ledger.claim(id,"search_memory",{ query: "query" }); f.ledger.deliver(id,"search_memory","exact");
  assert.throws(() => f.ledger.message({ message: { role: "toolResult",toolCallId: "call_one",toolName: "search_memory",content: [{ type: "text",text: "exact" }],isError: false } }));
});
test("descriptor-only observations never call getters or proxies, including unsupported blocks",() => {
  let touched = 0;
  const f = fixture();
  assert.throws(() => f.ledger.message({ get message() { touched++; return {}; } }));
  assert.throws(() => f.assistant([new Proxy({}, { ownKeys() { touched++; throw Error(); } })]));
  assert.equal(touched,0);
});
