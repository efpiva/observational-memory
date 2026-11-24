import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { addonPath, target } from "./host/capture-test-fixture.ts";
import { fixture, server, reply } from "./host/embedding-test-fixture.ts";
import { createNativeStageWorkers } from "./workers.ts";
import type { NativeStageParams, NativeStageTool } from "./workers.ts";
import type { MaintenanceCandidateRequest } from "@efpiva/observational-memory/maintenance-candidate";
import type { SessionScopeAccess } from "./host/session-access.ts";
import { inputHash } from "./worker-input.ts";

export const binding = loadNativeBinding(addonPath);
export const route = { provider: "synthetic-http", model: "text-model" };
export const ok = <T>(r: { status: string; result?: T }): T => { assert.equal(r.status,"ok",JSON.stringify(r)); return r.result!; };
const usage = { input: 100, output: 40, cacheRead: 0, cacheWrite: 0, totalTokens: 140,
  usageReport: { state: "available" }, contextUsage: { state: "available", promptTokens: 100, totalTokens: 140 }, cacheTelemetry: { state: "unavailable" } };
export type Context = { p: NativeStageParams; tools: NativeStageTool[]; input: any; turns: () => number;
  turn(blocks: unknown[], change?: (m: any) => void): void;
  call(name: string,args: any, options?: { observe?: boolean; mutate?: (m: any) => void }): Promise<any>;
  finish(): any; runner: ReturnType<typeof createNativeStageWorkers> };
/** Real addon + SessionAccess + production worker transport. No paid provider. */
export async function setup(kind: "observation" | "reflection" = "observation",timestampedInput = false,
  configure?: (f: Awaited<ReturnType<typeof fixture>>) => Promise<void>) {
  const http = await server((_req,res,body) => res.end(JSON.stringify(reply(body)))), f = await fixture(http.url);
  if (kind === "reflection") {
    const args = { databasePath: f.databasePath, scope: f.scope };
    const input = ok<any>(await f.store.prepareReflector({ ...args,processingStart: "0",limit: 64,maxBytes: 2097152 }));
    ok(await f.store.commitReflector({ ...args,input,batchId: "reflections",records: ["r1","r2"].map(id => ({ ...f.records[0], id, derivation: { kind: "reflection" as const, observationIds: ["one","two"] } })) }));
  }
  try { await configure?.(f); }
  catch (error) { await f.close(); await http.close(); throw error; }
  const { scoped,access } = await f.attach({ loadMemoryView: async () => binding });
  const snapshot = await scoped.readActiveMemorySnapshot("0"), bodies = [];
  for (const p of snapshot.active) bodies.push(ok(await scoped.readRecordBound(p.header,snapshot.cut))!);
  const request: MaintenanceCandidateRequest = { snapshot,bodies,recordKind: kind,classificationMode: "not_configured",pressureTokens: "12000",targetTokens: "8000",
    maxCandidates: 1,maxCandidateTextBytes: 65536,maxOrientationRecords: 0,maxOrientationTextBytes: 0,maxOutputBytes: 2097152 };
  f.f.cfg.plugins.entries["observational-memory"].hooks = { allowConversationAccess: true };
  let scenario: (c: Context) => Promise<unknown> = async c => { await c.call(`record_${kind}_maintenance`,{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); return c.finish(); };
  let calls = 0;
  const runner = createNativeStageWorkers({ config: f.f.config,binding,signal: f.f.host.signal,environment: target,
    host: { profileApi: f.f.api,currentConfig: () => f.f.cfg,resolveAgentWorkspaceDir: () => f.f.root,
      resolveDefaultModelForAgent: () => route,
      async runEmbeddedAgent(p) {
        calls++; assert.equal(p.streamParams?.maxTokens,1024); assert.equal(p.thinkLevel,"off"); assert.equal(p.reasoningLevel,"off");
        const tools = runner.toolFactory(p)!; assert.equal(tools.length,4);
        assert.deepEqual(tools.map(t => t.name),["search_memory","read_memory",`validate_${kind}_maintenance`,`record_${kind}_maintenance`]);
        const event = { runId: p.runId,sessionId: p.sessionId,...route,systemPrompt: `Native instructions\n${p.extraSystemPrompt}`,prompt: (timestampedInput ? "[Thu 2026-11-19 23:22 PST] " : "") + p.prompt,historyMessages: [],imagesCount: 0,tools };
        let turns = 0, ids = 0;
        const c: Context = { p,tools,input: event,runner,turns: () => turns,
          turn(blocks,change) {
            p.onAssistantMessageStart(); const callId = `${p.runId}:model:${++turns}`;
            const event = { runId: p.runId,sessionId: p.sessionId,sessionKey: p.sessionKey,callId,...route,api: "openai-responses",contextTokenBudget: 32768 };
            const modelContext = { ...p,modelProviderId: route.provider,modelId: route.model,contextTokenBudget: 32768 };
            runner.modelCallStarted(event,modelContext); runner.modelCallEnded({ ...event,outcome: "completed" },modelContext);
            const stopReason = blocks.some((b: any) => b.type === "toolCall") ? "toolUse" : "stop";
            const message = { role: "assistant",content: blocks,...route,api: "openai-responses",usage: structuredClone(usage),stopReason,
              diagnostics: [{ type: "openai_responses_terminal", timestamp: 1, details: { eventType: "response.completed", stopReason, endTurn: "absent" } }] };
            change?.(message); runner.messageObserver({ message },{ agentId: p.agentId,sessionKey: p.sessionKey });
          },
          async call(name,args,options = {}) {
            const id = `call_synthetic-${++ids}|fc_synthetic-${ids}`; c.turn([{ type: "text",text: "prose 雪㐀𠀀" },{ type: "toolCall",id,name,arguments: args }]);
            const tool = tools.find(t => t.name === name)!; let value: string, isError = false;
            try { tool.prepareArguments(args); value = (await tool.execute(id,args)).content[0].text; }
            catch (e) { if ((e as Error).message !== "invalid_tool_arguments") throw e; value = "invalid_tool_arguments"; isError = true; }
            const message = { role: "toolResult",toolCallId: id,toolName: name,content: [{ type: "text",text: value }],isError };
            options.mutate?.(message);
            if (options.observe !== false) runner.messageObserver({ message },{ agentId: p.agentId,sessionKey: p.sessionKey });
            return isError ? value : JSON.parse(value);
          },
          finish() {
            const entries = tools.map(t => ({ name: t.name,schemaHash: inputHash(JSON.stringify(t.parameters)),schemaChars: JSON.stringify(t.parameters).length }));
            return { meta: { agentMeta: { sessionId: `effective-${p.runId}`,provider: route.provider,model: route.model,agentHarnessId: "openclaw",contextTokens: 32768,assistantTurns: turns,
              usage: { usageReport: { state: "available" },input: turns*100,output: turns*40,cacheRead: 0,cacheWrite: 0,total: turns*140 },
              terminalReceipt: { runId: p.runId,sessionId: `effective-${p.runId}`,requested: route,effective: route,rerouted: false },
              contextBudgetStatus: { schemaVersion: 1,source: "pre-prompt-estimate",updatedAt: 1,sessionId: p.sessionId,...route,route: "fits",shouldCompact: false,estimatedPromptTokens: 4000,contextTokenBudget: 32768,promptBudgetBeforeReserve: 24576,reserveTokens: 8192,effectiveReserveTokens: 8192,remainingPromptBudgetTokens: 20576,overflowTokens: 0,toolResultReducibleChars: 0,messageCount: 0,unwindowedMessageCount: 0 } },
              systemPromptReport: { source: "run",sessionId: p.sessionId,sessionKey: p.sessionKey,...route,workspaceDir: p.workspaceDir,
                systemPrompt: { chars: event.systemPrompt.length,hash: inputHash(event.systemPrompt),projectContextChars: 0,nonProjectContextChars: event.systemPrompt.length },
                injectedWorkspaceFiles: [],skills: { promptChars: 0,hash: inputHash(""),entries: [] },tools: { listChars: 0,schemaChars: entries.reduce((n,t) => n+t.schemaChars,0),entries },currentTurn: { promptChars: p.prompt.length,runtimeContextChars: 0,modelOnlyPromptChars: 0 } },
              finalPromptText: p.prompt,aborted: false,replayInvalid: true,livenessState: "working",stopReason: "stop",completion: { stopReason: "stop",finishReason: "stop" } } };
          } };
        if (timestampedInput) runner.inputObserver(event,p);
        runner.messageObserver({ message: { role: "user",content: [{ type: "text",text: p.prompt }] } },{ agentId: p.agentId,sessionKey: p.sessionKey });
        if (!timestampedInput) runner.inputObserver(event,p);
        return scenario(c);
      } } });
  return { f,http,access,scoped,request,runner, calls: () => calls,
    scenario(fn: typeof scenario) { scenario = fn; },
    async run(override: SessionScopeAccess = scoped,signal?: AbortSignal,candidateRequest = request) {
      const before = await readFile(f.databasePath);
      try { return await runner.runMaintenance(candidateRequest,override,{ route,signal }); }
      finally { assert.deepEqual(await readFile(f.databasePath),before,"every worker outcome is unpersisted"); }
    },
    async close() { await runner.dispose(); await f.close(); await http.close(); } };
}
