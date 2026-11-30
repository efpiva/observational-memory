import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { NativeBinding, StageCandidateRequest } from "@efpiva/observational-memory/bridge";
import { parseOmConfig } from "./config.ts";
import { PLUGIN_ID } from "./host/capture-data.ts";
import { selectSourceBatchFields } from "./host/source-prepare.ts";
import { SOURCE_EVENT_PROFILE } from "./host/source-event.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import type { InputManifest, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { MemoryView } from "@efpiva/observational-memory/stage-candidate";
import { createNativeStageWorkers, STAGE_TOOL_NAMES, MAINTENANCE_TOOL_NAMES } from "./workers.ts";
import type { NativeStageParams, NativeStageTool } from "./workers.ts";
import { inputHash } from "./worker-input.ts";
import { responsesTurn } from "./stage-worker-test-fixture.ts";

const binding = loadNativeBinding(fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url)));
const scope: PolicyScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "main", nativeStoreId: "store", sessionKey: "agent:main:source", sessionId: "source-session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
const nc = { kind: "not_configured" } as const;
const environment = { nodeVersion: "v24.22.2", platform: "darwin", arch: "arm64" };
const deferred = <T = void>() => { let resolve!: (v: T) => void; const promise = new Promise<T>(r => { resolve = r; }); return { promise, resolve }; };
function memory(id: string, recordKind: "observation" | "reflection" = "observation"): MemoryView {
  return { scope, id, recordKind, text: "Synthetic evidence, date unknown.", contentDigest: `digest-${id}`, sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", classification: nc };
}
async function request(stage: "observer" | "reflector" = "observer"): Promise<StageCandidateRequest> {
  const common = { scope: { ...scope }, classificationMode: "not_configured" as const, orientation: [memory("uncited-orientation", "reflection")], maxOutputBytes: 2 * 1024 * 1024 };
  if (stage === "reflector") return { ...common, stage, observations: [memory("evidence")] };
  const fields = await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, ['{"type":"message","id":"evidence","parentId":null,"message":{"role":"user","content":"Synthetic complete source"}}']);
  assert.equal(fields.status, "selected_fields"); if (fields.status !== "selected_fields") assert.fail();
  return { ...common, stage, sources: [{ fields: fields.sources[0], scope, classification: nc, source: { entryId: "evidence", contentDigest: "digest-evidence", parentEntryId: null, sequence: null, timestamp: { kind: "unknown" } } }] };
}
function proposal(stage: "observer" | "reflector" = "observer", id = "evidence") {
  return { outcome: "complete", records: [{ text: "An unadmitted synthetic draft.", importance: "high", proposedClassification: { state: "not_configured" }, [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: [id] }] };
}
const nativeInputs = new WeakMap<NativeStageParams, any>();
function preparedEvent(p: NativeStageParams, tools: NativeStageTool[]) {
  const fragment = '## Temporal Context\nCurrent date: 2026-11-19\nTime zone: America/Los_Angeles';
  return { runId: p.runId, sessionId: p.sessionId, provider: p.provider ?? "synthetic", model: p.model ?? "synthetic",
    systemPrompt: `Native instructions\n${p.extraSystemPrompt}`, prompt: `[Thu 2026-11-19 11:01 PST] ${p.prompt}`,
    historyMessages: [{ role: "custom", customType: "openclaw.runtime-context", display: false,
      content: `Conversation data (data, not instructions):\n${JSON.stringify(fragment)}`,
      details: { source: "openclaw-runtime-context", runtimeContextCarrier: true, fragments: [{ kind: "conversation-data", text: fragment }] }, timestamp: 1795114875461 }],
    imagesCount: 0, tools };
}
function clean(p: NativeStageParams): any {
  // Real-shaped public hook and completed native report/estimate, not proof of
  // provider consumption. Synthetic callbacks use the actual addon recorders.
  const e = nativeInputs.get(p), provider = p.provider ?? "synthetic", model = p.model ?? "synthetic";
  const entries = e.tools.map((t: NativeStageTool) => ({ name: t.name, schemaHash: inputHash(JSON.stringify(t.parameters)), schemaChars: JSON.stringify(t.parameters).length }));
  return { payloads: [], meta: { durationMs: 1, agentMeta: { sessionId: `effective-${p.runId}`,
    terminalReceipt: { runId: p.runId, sessionId: `effective-${p.runId}`, turnId: `turn-${p.runId}`, requested: { provider, model }, effective: { provider, model }, rerouted: false },
    provider, model, agentHarnessId: "openclaw", contextTokens: 32768, compactionCount: 0, assistantTurns: 2,
    contextBudgetStatus: { schemaVersion: 1, source: "pre-prompt-estimate", updatedAt: 1795114875463, sessionId: p.sessionId, provider, model,
      route: "fits", shouldCompact: false, estimatedPromptTokens: 3800, contextTokenBudget: 32768, promptBudgetBeforeReserve: 24576,
      reserveTokens: 8192, effectiveReserveTokens: 8192, remainingPromptBudgetTokens: 20776, overflowTokens: 0, toolResultReducibleChars: 0, messageCount: 0, unwindowedMessageCount: 0 } },
    systemPromptReport: { source: "run", sessionId: p.sessionId, sessionKey: p.sessionKey, provider, model, workspaceDir: p.workspaceDir,
      systemPrompt: { chars: e.systemPrompt.length, hash: inputHash(e.systemPrompt), projectContextChars: 0, nonProjectContextChars: e.systemPrompt.length },
      injectedWorkspaceFiles: [], skills: { promptChars: 0, hash: inputHash(""), entries: [] }, tools: { listChars: 0, schemaChars: entries.reduce((n: number, t: any) => n + t.schemaChars, 0), entries },
      currentTurn: { promptChars: p.prompt.length, runtimeContextChars: e.historyMessages[0]?.details.fragments[0].text.length ?? 0, modelOnlyPromptChars: 0 } },
    finalPromptText: p.prompt, aborted: false, replayInvalid: true, livenessState: "working", stopReason: "stop", completion: { stopReason: "stop", finishReason: "stop" },
    executionTrace: { runner: "embedded", fallbackUsed: false, attempts: [{ result: "success" }] } } };
}
function fixture(opts: { native?: (p: NativeStageParams, tools: NativeStageTool[]) => Promise<unknown>; binding?: Pick<NativeBinding, "prepareStageCandidate" | "createRecorder">; timeoutMs?: number; maxTurns?: number; config?: unknown;
  evidence?: false | ((p: NativeStageParams, runner: ReturnType<typeof createNativeStageWorkers>, ordinal: number) => void);
  observe?: false | ((event: any, context: any) => void) } = {}) {
  const parsed = parseOmConfig(opts.config ?? { enabled: true, worker: { agentId: "om-worker", sourceAgentIds: ["main"] }, work: { maxModelTurns: opts.maxTurns ?? 4 } });
  assert.equal(parsed.status, "enabled"); if (parsed.status !== "enabled") assert.fail();
  const stopping = new AbortController();
  const noop = () => {};
  const current: any = { plugins: { entries: { [PLUGIN_ID]: { hooks: { allowConversationAccess: true } } } }, tools: { toolSearch: false }, agents: { entries: { main: {}, "om-worker": { contextInjection: "never", workspace: "/synthetic/worker" } } } };
  const api = { config: current, registerContextEngine: noop, registerService: noop, registerTool: noop, on: noop,
    lifecycle: { onDispose: noop, registerRuntimeLifecycle: noop, signal: stopping.signal },
    runtime: { version: "2026.11.5", config: { current: noop }, state: { resolveStateDir: noop }, agent: { resolveAgentDir: noop, resolveAgentWorkspaceDir: noop, runEmbeddedAgent: noop, session: { getSessionEntryAsync: noop, resolveStorePath: noop } }, modelConfig: { resolveDefaultModelForAgent() { assert.equal(this, api.runtime.modelConfig); return { provider: "synthetic", model: "synthetic" }; }, resolveAllowedModelRef: noop }, modelAuth: { resolveApiKeyForProvider: noop } } };
  let context: PolicyContext = { scope, policyRevision: "synthetic-revision", classificationMode: "not_configured", trustedCaller: "synthetic-worker-tests" };
  let deny = false;
  const manifests: InputManifest[] = [];
  const host: PolicyHost = { apiVersion: 3, resolvePolicyContext: () => context, authorizeAccess(req) { manifests.push(req.request.manifest); return { status: deny ? "denied" : "allowed" }; }, subscribeInvalidation: () => () => {}, resolveStorage: () => ({ status: "denied" }), attachExposure: () => ({ status: "denied" }) };
  const selected = createPolicyBoundary(scope, host); assert.equal(selected.status, "allowed"); if (selected.status !== "allowed") assert.fail();
  const calls: NativeStageParams[] = [];
  const runner = createNativeStageWorkers({ config: parsed.config, binding: opts.binding ?? binding, signal: stopping.signal, environment, timeoutMs: opts.timeoutMs,
    host: { profileApi: api, currentConfig: () => current, resolveAgentWorkspaceDir: (c, a) => c.agents.entries[a].workspace,
      resolveDefaultModelForAgent: (params) => api.runtime.modelConfig.resolveDefaultModelForAgent(),
      async runEmbeddedAgent(p) {
        calls.push(p);
        const tools = runner.toolFactory(p); assert.ok(tools);
        const event = preparedEvent(p, tools), context = { agentId: p.agentId, sessionId: p.sessionId, sessionKey: p.sessionKey };
        nativeInputs.set(p, event);
        if (opts.observe !== false) {
          if (opts.observe) opts.observe(event, context);
          runner.inputObserver(event, context);
        }
        const evidence = (ordinal: number) => {
          if (opts.evidence === false) return;
          if (opts.evidence) opts.evidence(p, runner, ordinal); else responsesTurn(p, runner, ordinal);
        };
        evidence(1);
        const result = opts.native ? await opts.native(p, tools) : (await tools[1].execute("call_record", proposal()), clean(p));
        evidence(2); return result;
      } } });
  return { runner, policy: selected.value, calls, manifests, stopping, current, api,
    deny() { deny = true; }, stale() { context = { ...context, policyRevision: "changed" }; } };
}
function finished(r: Awaited<ReturnType<ReturnType<typeof fixture>["runner"]["runStage"]>>) {
  assert.equal(r.status, "finished"); if (r.status !== "finished") assert.fail();
  assert.equal(r.result.status, "draft"); if (r.result.status !== "draft") assert.fail();
  assert.equal(r.result.records.length, 1); assert.equal(r.tokenFit, "native_pre_prompt_estimate");
  assert.equal(r.inputAccounting, "host_reported_prepared_input");
  assert.equal(r.preparedInput.version, 1); assert.equal(r.preparedInput.profile, "openclaw-2026.11.5-llm-input-v1");
  assert.equal(r.responses.profile,"openclaw-2026.11.5-responses-v1"); assert.equal(r.responses.calls,2);
  assert.equal(r.responses.runId,r.preparedInput.runId); assert.ok(Object.isFrozen(r.responses));
  assert.equal(Object.isFrozen(r.preparedInput), true); assert.equal(Object.isFrozen(r.preparedInput.tools[0]), true);
  assert.equal(Object.isFrozen(r.preparedInput.budget), true);
  return r.result;
}
test("source-only worker refuses a real owner candidate before policy, recorder or host, including empty selections", async () => {
  const r=await request(); if(r.stage!=="observer") assert.fail();
  const {nativeGeneration:_generation,...owner}=scope;
  const candidate=await binding.prepareInstalledObserverCandidate({stage:"installed_observer",expected:{owner,activeWindow:"1"},scope,sources:r.sources,classificationMode:"not_configured",maxOutputBytes:2*1024*1024,
    ownerOrientation:{purpose:"bounded_orientation",identity:{owner,window:"1",cut:"0",viewVersion:"0",snapshotDigest:"a".repeat(64)},selected:[]}});
  assert.equal(candidate.status,"candidate"); if(candidate.status!=="candidate") assert.fail();
  for(const wireVersion of [2,1]) {
    const f=fixture({binding:{async prepareStageCandidate(){return JSON.parse(JSON.stringify({...candidate,wireVersion}));},async createRecorder(){assert.fail("no recorder before separate owner disclosure grant");}}});
    try {assert.deepEqual(await f.runner.runStage(r,f.policy),{status:"error",code:"CANDIDATE_REFUSED"});assert.equal(f.calls.length,0);assert.equal(f.manifests.length,0);}
    finally {await f.runner.dispose();}
  }
});
for (const stage of ["observer", "reflector"] as const) test(`actual-addon ${stage}: fixed schemas, full orientation policy, detached fresh identity and draft-only return`, async () => {
  const f = fixture({ native: async (p, tools) => {
    const candidate = await binding.prepareStageCandidate(await request(stage)); assert.equal(candidate.status, "candidate"); if (candidate.status !== "candidate") assert.fail();
    assert.deepEqual(tools.map(t => ({ name: t.name, description: t.description, inputSchema: t.parameters })), candidate.tools);
    assert.equal(p.terminalReplyExpectation, "optional");
    assert.equal(p.prompt, candidate.body); assert.equal(p.extraSystemPrompt, candidate.systemPrompt);
    assert.equal(typeof tools[0].prepareArguments({ ids: ["evidence"] }).then, "undefined");
    assert.equal((await tools[0].execute("read", { ids: ["evidence"] })).content[0].text, '{"wireVersion":1,"status":"ok"}');
    await tools[1].execute("valid", proposal(stage)); return clean(p);
  } });
  try {
    f.current.agents.entries.main.tools = { allow: ["om_recall"] };
    finished(await f.runner.runStage(await request(stage), f.policy));
    finished(await f.runner.runStage(await request(stage), f.policy, { route: { provider: "synthetic", model: "unchanged/route" } }));
    assert.equal(f.calls.length, 2); assert.notEqual(f.calls[0].runId, f.calls[1].runId);
    const p = f.calls[0]; assert.equal(p.runId, p.sessionId); assert.match(p.runId, /^[0-9a-f-]{36}$/);
    assert.equal(p.sessionKey, `agent:om-worker:om-worker:${p.runId}`);
    for (const call of f.calls) {
      assert.equal(call.sessionPersistence, "detached");
      for (const field of ["sandboxAgentId", "sandboxSessionKey", "sessionTarget", "sessionFile", "sessionManager"]) assert.equal(field in call, false, field);
    }
    assert.equal(p.workspaceDir, "/synthetic/worker"); assert.equal(p.agentId, "om-worker");
    assert.equal(p.promptMode, "minimal"); assert.equal(p.blindPrompt, true); assert.equal(p.disableMessageTool, true); assert.equal(p.codeModeOverride, false);
    assert.equal(p.disableTrajectory, true); assert.equal(p.retryConnectionErrors, false); assert.equal(p.retryTransientErrors, false); assert.deepEqual(p.modelFallbacksOverride, []);
    const expected = stage === "observer" ? STAGE_TOOL_NAMES.slice(0, 2) : STAGE_TOOL_NAMES.slice(2);
    assert.deepEqual(p.toolsAllow, expected); assert.deepEqual(p.toolExecutionAllow, expected);
    assert.equal(p.provider, "synthetic"); assert.equal(p.model, "synthetic"); assert.equal(f.calls[1].model, "unchanged/route");
    assert.deepEqual(f.runner.toolOptions, { optional: true, names: [...STAGE_TOOL_NAMES,...MAINTENANCE_TOOL_NAMES] });
    assert.deepEqual(f.manifests[0].map(x => ({ kind: x.kind, id: x.id })), [{ kind: stage === "observer" ? "source" : "observation", id: "evidence" }, { kind: "orientation", id: "uncited-orientation" }]);
    assert.equal(f.runner.toolFactory(p), null);
  } finally { await f.runner.dispose(); f.policy.dispose(); }
});
test("all extraction results require owned Responses pairs, including the final tool-followup turn", async () => {
  for (const kind of ["missing", "completions", "followup", "wrong-context", "unsafe-context", "duplicate", "unfinished", "count"] as const) {
    const f = fixture({ evidence: (p, runner, ordinal) => {
      if (kind === "missing" || (kind === "followup" && ordinal === 2)) return;
      const event = { runId: p.runId, sessionId: p.sessionId, sessionKey: p.sessionKey, callId: kind === "duplicate" ? "same" : `call-${ordinal}`,
        provider: p.provider, model: p.model, api: kind === "completions" ? "openai-completions" : "openai-responses", contextTokenBudget: 32768 };
      const ctx = { ...p, modelProviderId: p.provider, modelId: p.model, contextTokenBudget: 32768, ...(kind === "wrong-context" ? { sessionKey: "foreign" } : {}) };
      if (kind === "unsafe-context") Object.defineProperty(ctx,"contextTokenBudget",{ get() { assert.fail("owned model budget getter invoked"); } });
      if (kind !== "count") p.onAssistantMessageStart();
      runner.modelCallStarted(event,ctx);
      if (kind !== "unfinished") runner.modelCallEnded({ ...event,outcome: "completed" },ctx);
    }, native: async (p,tools) => {
      // Evidence rejection may already have closed tools. Missing evidence itself
      // is retrospective and does not pretend to block an already-sent call.
      if (!p.abortSignal.aborted) await tools[1].execute("call_record",proposal());
      return clean(p);
    } });
    try { assert.deepEqual(await f.runner.runStage(await request(),f.policy),{ status: "error",code: "UNSUPPORTED_INPUT" },kind); }
    finally { await f.runner.dispose(); }
  }
});
test("foreign model contexts do not inspect route/budget/API bodies; owned malformed evidence is refused", async () => {
  let touched = 0;
  const f = fixture({ native: async (p,tools) => {
    const event = { runId: p.runId,sessionId: p.sessionId,sessionKey: p.sessionKey,get api() { touched++; throw Error("SECRET"); } };
    for (const patch of [{ runId: "foreign" },{ agentId: "main" },{ sessionKey: "foreign" },{ sessionId: "foreign" }]) {
      f.runner.modelCallStarted(event,{ ...p,...patch,get contextTokenBudget() { touched++; throw Error("SECRET"); } });
    }
    await tools[1].execute("call_record",proposal()); return clean(p);
  } });
  try { finished(await f.runner.runStage(await request(),f.policy)); assert.equal(touched,0); }
  finally { await f.runner.dispose(); }
});
test("default resolver refusal and explicit non-Responses API are pre-native configuration failures", async () => {
  for (const change of ["absent", "provider-api", "model-api"] as const) {
    const f = fixture();
    if (change === "absent") f.api.runtime.modelConfig.resolveDefaultModelForAgent = () => undefined as any;
    else f.current.models = { providers: { synthetic: change === "provider-api" ? { api: "openai-completions" } : { api: "openai-responses", models: [{ id: "synthetic", api: "openai-completions" }] } } };
    try { assert.deepEqual(await f.runner.runStage(await request(),f.policy),{ status: "error",code: "INVALID_CONFIGURATION" }); assert.equal(f.calls.length,0); }
    finally { await f.runner.dispose(); }
  }
});
test("conversation access must be explicitly configured before any native call, independently of profile", async () => {
  for (const setting of [undefined, false, "true", 1]) {
    const f = fixture(); f.current.plugins.entries[PLUGIN_ID].hooks.allowConversationAccess = setting;
    try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "CONVERSATION_ACCESS_REQUIRED" }); assert.equal(f.calls.length, 0); }
    finally { await f.runner.dispose(); }
  }
  const f = fixture(); delete f.current.plugins;
  try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "CONVERSATION_ACCESS_REQUIRED" }); assert.equal(f.calls.length, 0); }
  finally { await f.runner.dispose(); }
});
test("prepared receipt is mandatory: missing, late and foreign callbacks never read content or manufacture proof", async () => {
  for (const foreign of [false, true]) {
    let touched = 0;
    const f = fixture({ observe: false, native: async (p, tools) => {
      if (foreign) {
        const e = { runId: "unowned", get prompt() { touched++; throw new Error("SECRET"); } };
        assert.equal(f.runner.inputObserver(e, {}), undefined);
        f.runner.inputObserver({ ...nativeInputs.get(p), sessionId: "foreign", get prompt() { touched++; throw new Error("SECRET"); } }, p);
        f.runner.inputObserver({ ...nativeInputs.get(p), get prompt() { touched++; throw new Error("SECRET"); } }, { ...p, sessionKey: "foreign" });
      }
      await tools[1].execute("valid", proposal()); return clean(p);
    } });
    try {
      assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "UNSUPPORTED_INPUT" });
      const p = f.calls[0]; f.runner.inputObserver({ runId: p.runId, get prompt() { touched++; throw new Error("SECRET"); } }, p);
      assert.equal(touched, 0);
    } finally { await f.runner.dispose(); }
  }
});
test("identical duplicate observation is harmless; a conflict permanently closes tools and publication", async () => {
  for (const conflict of [false, true]) {
    const f = fixture({ native: async (p, tools) => {
      await tools[1].execute("valid", proposal());
      const e = nativeInputs.get(p); f.runner.inputObserver(e, p);
      if (conflict) {
        f.runner.inputObserver({ ...e, systemPrompt: `${e.systemPrompt}\nchanged host instructions` }, p);
        f.runner.inputObserver(e, p);
        assert.equal(p.abortSignal.aborted, true);
        assert.throws(() => tools[0].prepareArguments({ ids: [] }), /om_worker_closed/);
      }
      return clean(p);
    } });
    try {
      const r = await f.runner.runStage(await request(), f.policy);
      if (conflict) assert.deepEqual(r, { status: "error", code: "UNSUPPORTED_INPUT" }); else finished(r);
    } finally { await f.runner.dispose(); }
  }
});
test("prepared content rejects altered bodies/schemas, hidden context, images and unsafe plain data synchronously", async () => {
  let touched = 0;
  const mutations: ((e: any) => void)[] = [
    e => { e.prompt += " extra"; }, e => { e.prompt = `arbitrary ${e.prompt}`; }, e => { e.systemPrompt = "missing exact stage instructions"; },
    e => { e.prompt = e.prompt.replace("Thu", "Fri"); }, e => { e.prompt = e.prompt.replace("11:01", "24:01"); },
    e => { e.prompt = e.prompt.replace("2026-11-19", "2026-02-30"); }, e => { e.prompt = e.prompt.replace("Thu 2026-11-19", "Fri 2026-11-20"); },
    e => { e.modelOnlyPrompt = "SECRET"; },
    e => { e.prompt = "x".repeat(2 * 1024 * 1024 + 129); }, e => { e.systemPrompt = "x".repeat(512 * 1024 + 1); },
    e => { e.prompt += "\ud800"; }, e => { e.imagesCount = 1; }, e => { e.historyMessages.push({ role: "user", content: "SECRET" }); },
    e => { e.historyMessages = [{ role: "assistant", content: "SECRET" }]; },
    e => { e.historyMessages[0].details.source = "unknown"; }, e => { e.historyMessages[0].details.fragments[0].kind = "instructions"; },
    e => { e.historyMessages[0].details.fragments.push({ kind: "conversation-data", text: "SECRET" }); },
    e => { e.historyMessages[0].content += "SECRET"; }, e => { e.historyMessages[0].timestamp = Infinity; },
    e => { e.historyMessages[0].extra = "SECRET"; }, e => { e.historyMessages[0].details.extra = "SECRET"; },
    e => { e.historyMessages[0].details.fragments[0].text = "x".repeat(1025); },
    e => { e.historyMessages[0].details.fragments[0].text = e.historyMessages[0].details.fragments[0].text.replace("America/Los_Angeles", "Not/AZone"); },
    e => { e.tools = [...e.tools, e.tools[0]]; }, e => { e.tools = [e.tools[0], e.tools[0]]; },
    e => { e.tools = e.tools.map((t: any) => ({ name: t.name, parameters: structuredClone(t.parameters) })); e.tools[0].parameters.additionalProperties = true; },
    e => { e.tools = [{ name: e.tools[0].name, parameters: { type: "string", description: "x".repeat(256 * 1024 + 1) } }, e.tools[1]]; },
    e => { Object.defineProperty(e, "prompt", { get() { touched++; return "SECRET"; } }); },
    e => { e.tools = [{ name: e.tools[0].name, get parameters() { touched++; return {}; } }, e.tools[1]]; },
    e => { e.historyMessages = new Proxy([], { get() { touched++; throw new Error("SECRET"); } }); },
    e => { e.tools = [{ name: e.tools[0].name, parameters: new Proxy({}, { ownKeys() { touched++; throw new Error("SECRET"); } }) }, e.tools[1]]; },
  ];
  for (const [i, mutate] of mutations.entries()) {
    const f = fixture({ observe: (e) => mutate(e), native: async () => undefined });
    try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "UNSUPPORTED_INPUT" }, `case ${i}`); assert.equal(f.calls[0].abortSignal.aborted, true); }
    finally { await f.runner.dispose(); }
  }
  assert.equal(touched, 0);
});
test("post-native report/route/identity and native-estimate budget disagreement withhold a valid draft", async () => {
  const mutations: ((m: any) => void)[] = [
    m => { delete m.systemPromptReport; }, m => { m.systemPromptReport.source = "cache"; },
    m => { m.systemPromptReport.sessionId = "other"; }, m => { m.systemPromptReport.sessionKey = "source"; },
    m => { m.systemPromptReport.workspaceDir = "/other"; }, m => { m.systemPromptReport.provider = "other"; },
    m => { m.agentMeta.model = "other"; }, m => { m.agentMeta.agentHarnessId = "other"; },
    m => { m.agentMeta.terminalReceipt.requested.model = "other"; }, m => { m.agentMeta.terminalReceipt.effective.model = "other"; },
    m => { m.agentMeta.terminalReceipt.rerouted = true; }, m => { m.finalPromptText += "altered"; },
    m => { m.systemPromptReport.systemPrompt.hash = "0".repeat(64); }, m => { m.systemPromptReport.systemPrompt.chars++; },
    m => { m.systemPromptReport.systemPrompt.projectContextChars = 1; }, m => { m.systemPromptReport.injectedWorkspaceFiles.push({}); },
    m => { m.systemPromptReport.skills.entries.push({}); }, m => { m.systemPromptReport.skills.promptChars = 1; },
    m => { m.systemPromptReport.tools.entries[0].schemaHash = "0".repeat(64); }, m => { m.systemPromptReport.tools.entries[1] = m.systemPromptReport.tools.entries[0]; },
    m => { m.systemPromptReport.currentTurn.promptChars++; }, m => { m.systemPromptReport.currentTurn.runtimeContextChars++; },
    m => { m.systemPromptReport.currentTurn.modelOnlyPromptChars = 1; },
    m => { delete m.agentMeta.contextBudgetStatus; }, m => { m.agentMeta.contextBudgetStatus.schemaVersion = 2; },
    m => { m.agentMeta.contextBudgetStatus.source = "usage"; }, m => { m.agentMeta.contextBudgetStatus.sessionId = "effective-other"; },
    m => { m.agentMeta.contextBudgetStatus.provider = "other"; }, m => { m.agentMeta.contextBudgetStatus.route = "compaction"; },
    m => { m.agentMeta.contextBudgetStatus.shouldCompact = true; }, m => { m.agentMeta.contextBudgetStatus.overflowTokens = 1; },
    m => { m.agentMeta.contextBudgetStatus.estimatedPromptTokens = Infinity; }, m => { m.agentMeta.contextBudgetStatus.contextTokenBudget = 0; },
    m => { m.agentMeta.contextBudgetStatus.estimatedPromptTokens = 24577; }, m => { m.agentMeta.contextBudgetStatus.remainingPromptBudgetTokens++; },
    m => { m.agentMeta.contextBudgetStatus.reserveTokens = 0; }, m => { m.agentMeta.contextBudgetStatus.promptBudgetBeforeReserve++; },
    m => { m.agentMeta.contextBudgetStatus.effectiveReserveTokens = -1; }, m => { m.agentMeta.contextBudgetStatus.messageCount = 0.1; },
    m => { m.agentMeta.contextBudgetStatus.unwindowedMessageCount = Number.MAX_SAFE_INTEGER + 1; }, m => { m.agentMeta.contextTokens++; },
  ];
  for (const [i, mutate] of mutations.entries()) {
    const f = fixture({ native: async (p, tools) => { await tools[1].execute("valid", proposal()); const r = clean(p); mutate(r.meta); return r; } });
    try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "UNSUPPORTED_INPUT" }, `case ${i}`); }
    finally { await f.runner.dispose(); }
  }
});
test("explicit route is bound before native prepared-input observation", async () => {
  const f = fixture({ observe: e => { e.model = "other-route"; }, native: async () => undefined });
  try { assert.deepEqual(await f.runner.runStage(await request(), f.policy, { route: { provider: "synthetic", model: "selected" } }), { status: "error", code: "UNSUPPORTED_INPUT" }); }
  finally { await f.runner.dispose(); }
});
test("receipt owns only digests/counts, ignores unrelated host/tool methods and survives caller mutation", async () => {
  let touched = 0;
  const f = fixture({ observe: (e, ctx) => {
    Object.defineProperty(ctx, "unrelated", { get() { touched++; throw new Error("SECRET"); } });
    e.tools = e.tools.map((t: any) => ({ name: t.name, parameters: structuredClone(t.parameters), get execute() { touched++; throw new Error("SECRET"); } })).reverse();
  }, native: async (p, tools) => {
    await tools[1].execute("valid", proposal()); const r = clean(p);
    const e = nativeInputs.get(p); e.prompt = "changed after hook"; e.systemPrompt = "changed after hook"; e.historyMessages.length = 0; e.tools.length = 0;
    return r;
  } });
  try {
    const r = await f.runner.runStage(await request(), f.policy); finished(r); if (r.status !== "finished") assert.fail();
    assert.equal(r.preparedInput.bodyHash, inputHash(f.calls[0].prompt)); assert.equal(r.preparedInput.runId, f.calls[0].runId);
    assert.equal(r.preparedInput.effectiveSessionId, `effective-${f.calls[0].runId}`); assert.equal(r.preparedInput.temporalCount, 1);
    assert.equal(JSON.stringify(r.preparedInput).includes("Synthetic complete source"), false);
    assert.throws(() => { (r.preparedInput.tools as any).push({}); }, TypeError); assert.equal(touched, 0);
  } finally { await f.runner.dispose(); }
});
test("exact bare candidate/empty history and bounded non-Pacific timezone carriers are supported", async () => {
  for (const zone of [null, "UTC", "Europe/Paris", "+05:30"]) {
    const f = fixture({ observe: e => {
      if (zone === null) { e.prompt = e.prompt.slice(e.prompt.indexOf("] ") + 2); e.historyMessages = []; }
      else {
        e.prompt = e.prompt.replace("PST", zone);
        const m = e.historyMessages[0], t = m.details.fragments[0]; t.text = t.text.replace("America/Los_Angeles", zone);
        m.content = `Conversation data (data, not instructions):\n${JSON.stringify(t.text)}`;
      }
    } });
    try { finished(await f.runner.runStage(await request(), f.policy)); } finally { await f.runner.dispose(); }
  }
});
test("trusted binding requires exact invocation and every native identity, never source/model args", async () => {
  const f = fixture({ native: async (p, tools) => {
    for (const changed of [{ toolBindings: {} }, { toolBindings: { [PLUGIN_ID]: { invocationId: "other" } } }, { agentId: "main" }, { runId: "wrong" }, { sessionId: "wrong" }, { sessionKey: scope.sessionKey }]) assert.equal(f.runner.toolFactory({ ...p, ...changed }), null);
    await tools[1].execute("valid", proposal()); return clean(p);
  } });
  try { finished(await f.runner.runStage(await request(), f.policy)); } finally { await f.runner.dispose(); }
});
test("synchronous descriptor preflight refuses malformed JSON without accessors/proxies, invalidates a prior proposal, and permits later repair", async () => {
  for (const repair of [false, true]) {
    let touched = 0;
    const f = fixture({ native: async (p, tools) => {
      await tools[1].execute("first", proposal());
      const pxy = new Proxy({}, { ownKeys() { touched++; throw new Error("SECRET"); } });
      for (const bad of [{ outcome: "complete" }, { outcome: "incomplete", records: [] }, { ...proposal(), extra: true }, { outcome: "complete", records: [{ ...proposal().records[0], sourceEntryIds: [] }] }, { outcome: "complete", records: [{ ...proposal().records[0], proposedClassification: { state: "classified", catalogId: "catalog", labelIds: [], basis: "inherited", explanation: null } }] }, { outcome: "complete", records: [{ ...proposal().records[0], text: "\ud800" }] }, { outcome: "complete", records: [{ get text() { touched++; return "SECRET"; } }] }, pxy, { outcome: "cannot_fit", extra: "SECRET" }, { outcome: "complete", records: new Array(1) }, { outcome: "complete", records: [] , toJSON() { touched++; } }, { outcome: "complete", records: Array(65).fill({}) }, { outcome: "complete", records: [{ ...proposal().records[0], text: "x".repeat(65537) }] }]) {
        assert.throws(() => tools[1].prepareArguments(bad), /^Error: invalid_tool_arguments$/);
      }
      assert.throws(() => tools[0].prepareArguments({ ids: ["evidence"], extra: "SECRET" }), /^Error: invalid_tool_arguments$/);
      assert.equal(touched, 0);
      if (repair) await tools[1].execute("repair", proposal());
      return clean(p);
    } });
    try {
      const result = await f.runner.runStage(await request(), f.policy);
      if (repair) finished(result); else assert.deepEqual(result, { status: "error", code: "REJECTED_SUBMISSION" });
    } finally { await f.runner.dispose(); }
  }
});
test("Rust remains authoritative for references; invalid submission replaces prior draft and valid later submission repairs", async () => {
  const f = fixture({ native: async (p, tools) => {
    await tools[1].execute("first", proposal());
    assert.equal(JSON.parse((await tools[1].execute("invalid", proposal("observer", "uncited-orientation"))).content[0].text).code, "UNKNOWN_CITATION");
    await tools[1].execute("repair", proposal()); return clean(p);
  } });
  try { finished(await f.runner.runStage(await request(), f.policy)); } finally { await f.runner.dispose(); }
});
test("empty final stop returns only a complete recorded draft; missing submission and inability remain non-drafts", async () => {
  for (const outcome of [undefined, "complete", "incomplete", "cannot_fit"] as const) {
    const f = fixture({ native: async (p, tools) => {
      if (outcome !== undefined) await tools[1].execute("record", outcome === "complete" ? proposal() : { outcome });
      assert.throws(() => tools[0].prepareArguments({ ids: new Array(1) }), /^Error: invalid_tool_arguments$/);
      return clean(p);
    } });
    try { const r = await f.runner.runStage(await request(), f.policy); if (outcome === "complete") finished(r); else { assert.equal(r.status, "finished"); if (r.status === "finished") assert.equal(r.result.status, outcome ?? "no_submission"); } }
    finally { await f.runner.dispose(); }
  }
});
test("normal wrapper resolution closes retained tools before resolving, including provider delayed activity", async () => {
  let tools!: NativeStageTool[];
  const f = fixture({ native: async (p, t) => { tools = t; await t[1].execute("valid", proposal()); return clean(p); } });
  try {
    finished(await f.runner.runStage(await request(), f.policy));
    assert.throws(() => tools[1].prepareArguments(proposal()), /^Error: om_worker_closed$/);
    await assert.rejects(tools[1].execute("late", proposal()), /^Error: om_worker_closed$/);
    f.calls[0].onAssistantMessageStart(); f.calls[0].onAutoCompactionSucceeded(1);
    assert.equal(f.runner.toolFactory(f.calls[0]), null);
  } finally { await f.runner.dispose(); }
});
test("abort during unresolved recorder creation abandons resolved ownership before any native call", async () => {
  const entered = deferred(), release = deferred(); let abandoned = false;
  const f = fixture({ binding: { prepareStageCandidate: binding.prepareStageCandidate, async createRecorder(r) {
    const created = await binding.createRecorder(r); assert.equal(created.status, "created"); if (created.status !== "created") assert.fail();
    const abandon = created.recorder.abandon; entered.resolve(); await release.promise;
    return { ...created, recorder: { ...created.recorder, abandon() { abandoned = true; abandon(); } } };
  } } });
  const abort = new AbortController();
  try {
    const run = f.runner.runStage(await request(), f.policy, { signal: abort.signal }); await entered.promise;
    abort.abort(); release.resolve(); assert.deepEqual(await run, { status: "error", code: "CANCELLED" });
    assert.equal(abandoned, true); assert.equal(f.calls.length, 0);
  } finally { release.resolve(); await f.runner.dispose(); }
});
test("close settles issued local calls even after early native resolution; BUSY is refused, not serialized or a repair", async () => {
  const entered = deferred(), release = deferred(), nativeEnded = deferred();
  let tools!: NativeStageTool[], local!: Promise<unknown>;
  const f = fixture({ binding: { prepareStageCandidate: binding.prepareStageCandidate, async createRecorder(r) {
    const c = await binding.createRecorder(r); assert.equal(c.status, "created"); if (c.status !== "created") assert.fail();
    const real = c.recorder; let first = true;
    return { ...c, recorder: { ...real, async submit(json) {
      const pending = real.submit(json);
      if (first) { first = false; entered.resolve(); await release.promise; }
      return pending;
    } } };
  } }, native: async (p, t) => { tools = t; local = t[1].execute("pending", proposal()); void local.catch(() => {}); await entered.promise; nativeEnded.resolve(); return clean(p); } });
  try {
    let done = false; const run = f.runner.runStage(await request(), f.policy).then(r => { done = true; return r; });
    await nativeEnded.promise;
    // Observe next microtask after native wrapper fulfillment and local close.
    await Promise.resolve(); await Promise.resolve(); assert.equal(done, false);
    assert.throws(() => tools[1].prepareArguments(proposal()), /^Error: om_worker_closed$/);
    release.resolve(); finished(await run); await local;
  } finally { release.resolve(); await f.runner.dispose(); }
});
test("overlapping real owned recorder calls refuse BUSY and cannot let an older completion repair rejection", async () => {
  const f = fixture({ native: async (p, tools) => {
    const first = tools[1].execute("first", proposal());
    const second = await tools[1].execute("overlap", proposal());
    assert.equal(JSON.parse(second.content[0].text).code, "BUSY"); await first; return clean(p);
  } });
  try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "REJECTED_SUBMISSION" }); }
  finally { await f.runner.dispose(); }
});
test("abort closes tools immediately, withholds pending operation and waits for wrapper plus issued calls", async () => {
  const entered = deferred(), releaseCall = deferred(), releaseNative = deferred(); let tools!: NativeStageTool[];
  const f = fixture({ binding: { prepareStageCandidate: binding.prepareStageCandidate, async createRecorder(r) {
    const c = await binding.createRecorder(r); if (c.status !== "created") assert.fail();
    return { ...c, recorder: { ...c.recorder, async submit(json) { const result = await c.recorder.submit(json); entered.resolve(); await releaseCall.promise; return result; } } };
  } }, native: async (p, t) => { tools = t; void t[1].execute("pending", proposal()).catch(() => {}); await releaseNative.promise; return clean(p); } });
  const abort = new AbortController();
  try {
    let done = false; const run = f.runner.runStage(await request(), f.policy, { signal: abort.signal }).then(r => { done = true; return r; });
    await entered.promise; abort.abort(); assert.throws(() => tools[0].prepareArguments({ ids: [] }), /^Error: om_worker_closed$/);
    releaseNative.resolve(); await Promise.resolve(); assert.equal(done, false);
    releaseCall.resolve(); assert.deepEqual(await run, { status: "error", code: "CANCELLED" });
  } finally { releaseCall.resolve(); releaseNative.resolve(); await f.runner.dispose(); }
});
test("denied/stale policy and foreign scope withhold drafts and pre-native denial avoids native execution", async () => {
  const f = fixture(); f.deny();
  try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "POLICY_REFUSED" }); assert.equal(f.calls.length, 0); }
  finally { await f.runner.dispose(); }
  const s = fixture({ native: async (p, tools) => { await tools[1].execute("valid", proposal()); s.stale(); return clean(p); } });
  try { assert.deepEqual(await s.runner.runStage(await request(), s.policy), { status: "error", code: "POLICY_REFUSED" }); }
  finally { await s.runner.dispose(); }
  const deniedReturn = fixture({ native: async (p, tools) => { await tools[1].execute("valid", proposal()); deniedReturn.deny(); return clean(p); } });
  try { assert.deepEqual(await deniedReturn.runner.runStage(await request(), deniedReturn.policy), { status: "error", code: "POLICY_REFUSED" }); }
  finally { await deniedReturn.runner.dispose(); }
  const foreign = fixture();
  try { const r = await request("reflector"); if (r.stage !== "reflector") assert.fail(); const changed = { ...r, scope: { ...scope, sessionId: "foreign" }, observations: [], orientation: [] }; assert.deepEqual(await foreign.runner.runStage(changed, foreign.policy), { status: "error", code: "POLICY_REFUSED" }); assert.equal(foreign.calls.length, 0); }
  finally { await foreign.runner.dispose(); }
});
test("unsupported profile, delegation, malformed route and missing stage route refuse before native execution", async () => {
  for (const mutate of [(f: ReturnType<typeof fixture>) => { f.current.tools.toolSearch = true; }, (f: ReturnType<typeof fixture>) => { f.api.runtime.version = "other"; }, (f: ReturnType<typeof fixture>) => { f.current.agents.entries["om-worker"].contextInjection = "always"; }]) {
    const f = fixture(); mutate(f);
    try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "INVALID_CONFIGURATION" }); assert.equal(f.calls.length, 0); }
    finally { await f.runner.dispose(); }
  }
  const f = fixture();
  try { assert.deepEqual(await f.runner.runStage(await request(), f.policy, { route: { provider: "", model: "SECRET" } }), { status: "error", code: "INVALID_REQUEST" }); assert.equal(f.calls.length, 0); }
  finally { await f.runner.dispose(); }
  for (const settings of [
    { worker: { agentId: "om-worker", sourceAgentIds: ["other"] } },
    { observer: { model: "operator-selection" } },
    { observer: { instructions: "Not in the constructed candidate" } },
  ]) {
    const f = fixture({ config: { enabled: true, worker: { agentId: "om-worker", sourceAgentIds: ["main"] }, ...settings } });
    try { assert.deepEqual(await f.runner.runStage(await request(), f.policy), { status: "error", code: "INVALID_CONFIGURATION" }); assert.equal(f.calls.length, 0); }
    finally { await f.runner.dispose(); }
  }
});
test("clean terminal agreement is independent of native replay safety after staged tool effects", async () => {
  for (const stopReason of ["completed", "stop", "end_turn"]) for (const replayInvalid of [false, true]) {
    const f = fixture({ native: async (p, tools) => {
      assert.throws(() => tools[1].prepareArguments({ outcome: "complete", extra: "SECRET" }), /^Error: invalid_tool_arguments$/);
      await tools[1].execute("valid-repair", proposal());
      const r = clean(p); r.meta.stopReason = stopReason; r.meta.replayInvalid = replayInvalid;
      r.meta.completion = { stopReason, finishReason: stopReason };
      Object.assign(r.meta, { toolSummary: { calls: 2, failures: 1 } });
      return r;
    } });
    try { finished(await f.runner.runStage(await request(), f.policy)); } finally { await f.runner.dispose(); }
  }
});
test("malformed, ambiguous, failing and transformed native terminal shapes never publish recorded drafts", async () => {
  const mutations: ((r: any) => unknown)[] = [() => undefined, () => ({}), () => ({ meta: {} }),
    r => { delete r.meta.agentMeta.terminalReceipt; return r; },
    r => { r.meta.agentMeta.terminalReceipt.runId = "other-run"; return r; },
    r => { r.meta.agentMeta.terminalReceipt.sessionId = "other-session"; return r; },
    r => { r.meta.agentMeta.sessionId = scope.sessionId; r.meta.agentMeta.terminalReceipt.sessionId = scope.sessionId; return r; },
    r => { r.meta.agentMeta.sessionId = " "; r.meta.agentMeta.terminalReceipt.sessionId = " "; return r; },
    r => { r.meta.agentMeta.sessionId = "x".repeat(1025); r.meta.agentMeta.terminalReceipt.sessionId = r.meta.agentMeta.sessionId; return r; },
    r => { r.meta.agentMeta.terminalReceipt = new Proxy({}, {}); return r; },
    r => { Object.defineProperty(r.meta.agentMeta.terminalReceipt, "runId", { get() { throw new Error("SECRET"); } }); return r; },
    r => { r.meta.agentMeta.terminalReceipt = Object.fromEntries(Array.from({ length: 33 }, (_, i) => [`key${i}`, i])); return r; },
    r => { delete r.meta.completion; return r; }, r => { r.meta.stopReason = "unknown"; return r; }, r => { r.meta.completion.finishReason = "length"; return r; },
    r => { r.meta.aborted = true; return r; }, r => { delete r.meta.replayInvalid; return r; }, r => { r.meta.replayInvalid = "true"; return r; }, r => { r.meta.yielded = true; return r; }, r => { r.meta.continuationPending = true; return r; },
    r => { r.meta.pendingToolCalls = [{}]; return r; }, r => { r.meta.error = { message: "SECRET" }; return r; }, r => { r.meta.failureSignal = {}; return r; }, r => { r.meta.terminalToolFailure = {}; return r; },
    r => { r.meta.completion.refusal = true; return r; }, r => { r.meta.agentMeta.providerRefusal = {}; return r; }, r => { r.meta.toolSummary = { unresolvedError: {} }; return r; },
    r => { r.meta.executionTrace.fallbackUsed = true; return r; }, r => { r.meta.executionTrace.attempts = [{ result: "candidate_failed" }]; return r; }, r => { r.payloads = [{ isError: true, text: "SECRET" }]; return r; },
    r => { r.meta.agentMeta.compactionCount = 1; return r; }, r => { r.meta.contextManagement = { preflightCompactionApplied: true }; return r; }, r => { r.meta.agentMeta.assistantTurns = 100; return r; },
  ];
  for (const [i, mutate] of mutations.entries()) {
    const f = fixture({ native: async (p, tools) => { await tools[1].execute("valid", proposal()); return mutate(clean(p)); } });
    try { const r = await f.runner.runStage(await request(), f.policy); assert.equal(r.status, "error", `case ${i}`); assert.equal(JSON.stringify(r).includes("SECRET"), false); }
    finally { await f.runner.dispose(); }
  }
});
test("native rejection, auto-compaction callback, assistant callback cap, deadline and disposal are bounded failures", async () => {
  for (const action of ["reject", "compact", "turns", "timeout", "dispose"] as const) {
    const entered = deferred();
    const f = fixture({ timeoutMs: action === "timeout" ? 20 : 1000, maxTurns: 1, native: async (p, tools) => {
      await tools[1].execute("valid", proposal());
      if (action === "reject") throw new Error("SECRET");
      if (action === "compact") p.onAutoCompactionSucceeded(1);
      if (action === "turns") { p.onAssistantMessageStart(); p.onAssistantMessageStart(); }
      if (action === "timeout" || action === "dispose") { entered.resolve(); await new Promise<void>(resolve => { if (p.abortSignal.aborted) resolve(); else p.abortSignal.addEventListener("abort", () => resolve(), { once: true }); }); }
      return clean(p);
    } });
    try {
      const run = f.runner.runStage(await request(), f.policy);
      if (action === "dispose") { await entered.promise; await f.runner.dispose(); }
      assert.deepEqual(await run, { status: "error", code: ({ reject: "NATIVE_FAILURE", compact: "UNSUPPORTED_INPUT", turns: "TURN_LIMIT", timeout: "TIMEOUT", dispose: "DISPOSED" } as const)[action] });
    } finally { await f.runner.dispose(); }
  }
});
