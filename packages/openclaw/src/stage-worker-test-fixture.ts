import { inputHash } from "./worker-input.ts";
import type { NativeStageParams, NativeStageTool, createNativeStageWorkers } from "./workers.ts";

export function responsesTurn(p: NativeStageParams, workers: ReturnType<typeof createNativeStageWorkers>, ordinal: number, changes: Record<string, unknown> = {}) {
  p.onAssistantMessageStart();
  const event = { runId: p.runId, sessionId: p.sessionId, sessionKey: p.sessionKey, callId: `${p.runId}:model:${ordinal}`,
    provider: p.provider, model: p.model, api: "openai-responses", contextTokenBudget: 32768, ...changes };
  const ctx = { ...p, modelProviderId: p.provider, modelId: p.model, contextTokenBudget: 32768 };
  workers.modelCallStarted(event, ctx); workers.modelCallEnded({ ...event, outcome: "completed" }, ctx);
}

/** Synthetic host receipts around the production candidate/worker/recorder path. */
export function clean(p: NativeStageParams, event: any, tools: NativeStageTool[]) {
  const provider = "synthetic", model = "synthetic";
  const entries = tools.map(t => ({ name: t.name, schemaHash: inputHash(JSON.stringify(t.parameters)), schemaChars: JSON.stringify(t.parameters).length }));
  return { meta: { agentMeta: { sessionId: `effective-${p.runId}`, provider, model, agentHarnessId: "openclaw", contextTokens: 32768, compactionCount: 0, assistantTurns: 2,
    terminalReceipt: { runId: p.runId, sessionId: `effective-${p.runId}`, turnId: `turn-${p.runId}`, requested: { provider, model }, effective: { provider, model }, rerouted: false },
    contextBudgetStatus: { schemaVersion: 1, source: "pre-prompt-estimate", updatedAt: 1795114875463, sessionId: p.sessionId, provider, model,
      route: "fits", shouldCompact: false, estimatedPromptTokens: 3800, contextTokenBudget: 32768, promptBudgetBeforeReserve: 24576,
      reserveTokens: 8192, effectiveReserveTokens: 8192, remainingPromptBudgetTokens: 20776, overflowTokens: 0, toolResultReducibleChars: 0, messageCount: 0, unwindowedMessageCount: 0 } },
    systemPromptReport: { source: "run", sessionId: p.sessionId, sessionKey: p.sessionKey, provider, model, workspaceDir: p.workspaceDir,
      systemPrompt: { chars: event.systemPrompt.length, hash: inputHash(event.systemPrompt), projectContextChars: 0, nonProjectContextChars: event.systemPrompt.length },
      injectedWorkspaceFiles: [], skills: { promptChars: 0, hash: inputHash(""), entries: [] }, tools: { listChars: 0, schemaChars: entries.reduce((n, t) => n + t.schemaChars, 0), entries },
      currentTurn: { promptChars: p.prompt.length, runtimeContextChars: 0, modelOnlyPromptChars: 0 } },
    finalPromptText: p.prompt, aborted: false, replayInvalid: true, livenessState: "working", stopReason: "stop", completion: { stopReason: "stop", finishReason: "stop" },
  } };
}
