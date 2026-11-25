/** Shape-preserving synthetic reconstruction of the stopped qualification's 12
 * events. Bodies/IDs/times are shortened; no live history or host access. See
 * docs/qualification/installed-history-compatibility.md for producer evidence. */
export function installedHistoryEvents(sessionId: string, activation: unknown, reply: unknown): Record<string, any>[] {
  const user = { role: "user", content: "synthetic retained input", timestamp: 1000, idempotencyKey: "retained:user",
    __openclaw: { senderIsOwner: false, senderId: "gateway-owner", senderIdentity: { type: "profile", id: "gateway-owner" },
      requesterOrigin: { sessionKey: "agent:main:synthetic", operatorProfileId: "gateway-owner" },
      modelPromptProjection: { version: 1, text: "synthetic retained input" } } };
  const assistant = { role: "assistant", content: [{ type: "text", text: "synthetic retained answer",
    textSignature: '{"v":1,"id":"msg_synthetic","phase":"final_answer"}' }], api: "openai-responses", provider: "synthetic", model: "synthetic",
    usage: { input: 100, output: 40, cacheRead: 0, cacheWrite: 0, contextUsage: { state: "available", promptTokens: 100, totalTokens: 140 },
      totalTokens: 140, reasoningTokens: 0, usageReport: { state: "available" }, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: "stop", timestamp: 1000, responseId: "resp_synthetic", responseModel: "synthetic",
    diagnostics: [{ type: "openai_responses_terminal", timestamp: 1000, details: { eventType: "response.completed", stopReason: "stop", endTurn: "absent" } }],
    __openclaw: { runId: "synthetic-retained" } };
  const routeKey = JSON.stringify(["synthetic", "synthetic", "openai-responses", "http://127.0.0.1:45319/v1", false, null]);
  const events: Record<string, any>[] = [
    { type: "session", version: 4, id: sessionId, timestamp: "1970-01-01T00:00:01.000Z", cwd: "/synthetic" },
    { type: "model_change", provider: "synthetic", modelId: "synthetic" },
    { type: "thinking_level_change", thinkingLevel: "off" },
    { type: "custom", customType: "model-snapshot", data: { timestamp: 1000, provider: "synthetic", modelApi: "openai-responses", modelId: "synthetic" } },
    { type: "message", message: user },
    { type: "custom", customType: "openclaw.system-prompt", data: { routeKey, historyId: null, toolPolicy: "a".repeat(64), tools: [] } },
    { type: "message", message: assistant },
    { type: "custom", customType: "openclaw:bootstrap-context:full", data: { timestamp: 1000, runId: "synthetic-retained", sessionId } },
    { type: "message", message: activation },
    { type: "custom", customType: "openclaw.system-prompt", data: { routeKey, historyId: null, toolPolicy: "b".repeat(64), tools: [
      { name: "om_recall", description: "Synthetic tool description", parameters: { type: "object", additionalProperties: false, required: ["id"],
        properties: { id: { type: "string", minLength: 1, maxLength: 1024 }, cursor: { type: "string", minLength: 1, maxLength: 128 } } } },
    ] } },
    { type: "message", message: reply },
    { type: "custom", customType: "openclaw:bootstrap-context:full", data: { timestamp: 1000, runId: "synthetic-activation", sessionId } },
  ];
  for (let i = 1; i < events.length; ++i) Object.assign(events[i], { id: i === 8 ? "user-entry" : i === 10 ? "terminal" : `native-${i}`,
    parentId: i === 1 ? null : events[i - 1].id, timestamp: "1970-01-01T00:00:01.000Z" });
  return events;
}

/** Independent canonical spelling used only for expected snapshot hash/bytes. */
export function canonicalHistoryJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalHistoryJson).join(",")}]`;
  if (value !== null && typeof value === "object") return `{${Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([k, v]) => `${JSON.stringify(k)}:${canonicalHistoryJson(v)}`).join(",")}}`;
  return JSON.stringify(value);
}
