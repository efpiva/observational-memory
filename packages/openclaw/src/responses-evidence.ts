import { inputFields, inputHash } from "./worker-input.ts";
import type { PreparedInputReceipt } from "./worker-input.ts";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array } from "@efpiva/observational-memory/recording-wire";

export const RESPONSES_PROFILE = "openclaw-2026.11.5-responses-v1" as const;
const invalid = (): never => { throw new Error("OM_UNSUPPORTED_INPUT"); };
export interface ResponsesReceipt {
  readonly version: 1; readonly profile: typeof RESPONSES_PROFILE;
  readonly correspondence: "retrospective-model-events";
  readonly agentId: string; readonly runId: string; readonly requestedSessionId: string; readonly sessionKey: string;
  readonly provider: string; readonly model: string; readonly contextTokenBudget: number;
  readonly calls: number; readonly evidenceDigest: string;
}
/** Additional acceptance evidence, not a blocking hook or a provider-wire receipt. */
export function createResponsesEvidence(identity: { agentId: string; runId: string; sessionId: string; sessionKey: string },
  route: { provider: string; model: string }, maxTurns: number) {
  let active: string | undefined, budget = 0;
  const starts = new Set<string>(), completed: string[] = [];
  return Object.freeze({
    model(event: unknown, end: boolean) {
      const e = inputFields(event, ["callId", "provider", "model", "api", "contextTokenBudget", "outcome"]);
      if (e.api !== "openai-responses" || e.provider !== route.provider || e.model !== route.model
        || !Number.isSafeInteger(e.contextTokenBudget) || e.contextTokenBudget <= 0 || (budget && budget !== e.contextTokenBudget)) invalid();
      const id = text(e.callId, 256);
      if (end) {
        if (active !== id || e.outcome !== "completed") invalid();
        active = undefined; completed.push(id);
      } else {
        if (active || starts.has(id) || starts.size >= maxTurns) invalid();
        starts.add(id); active = id;
      }
      budget = e.contextTokenBudget;
    },
    finish(native: unknown, prepared: PreparedInputReceipt, callbacks: number): ResponsesReceipt {
      const a = inputFields(inputFields(inputFields(native, ["meta"]).meta, ["agentMeta"]).agentMeta, ["assistantTurns"]);
      if (active || !completed.length || completed.length !== starts.size || completed.length !== a.assistantTurns
        || callbacks !== completed.length || prepared.agentId !== identity.agentId || prepared.runId !== identity.runId
        || prepared.requestedSessionId !== identity.sessionId || prepared.sessionKey !== identity.sessionKey
        || prepared.provider !== route.provider || prepared.model !== route.model || prepared.budget.contextTokenBudget !== budget) invalid();
      return Object.freeze({ version: 1, profile: RESPONSES_PROFILE, correspondence: "retrospective-model-events",
        agentId: identity.agentId, runId: identity.runId, requestedSessionId: identity.sessionId, sessionKey: identity.sessionKey,
        ...route, contextTokenBudget: budget, calls: completed.length,
        evidenceDigest: inputHash(JSON.stringify({ identity, route, budget, completed })) });
    },
  });
}
/** Consumers independently bind the receipt to their prepared-input identity and route. */
export function verifyResponsesReceipt(value: unknown, prepared: PreparedInputReceipt,
  profile: PreparedInputReceipt["profile"] = "openclaw-2026.11.5-llm-input-v1"): boolean {
  try {
    const r = plainData(value, ["version", "profile", "correspondence", "agentId", "runId", "requestedSessionId", "sessionKey", "provider", "model", "contextTokenBudget", "calls", "evidenceDigest"]);
    return prepared.version === 1 && prepared.profile === profile
      && r.version === 1 && r.profile === RESPONSES_PROFILE && r.correspondence === "retrospective-model-events"
      && ["agentId", "runId", "requestedSessionId", "sessionKey", "provider", "model"].every(k => text(r[k], 1024) === (prepared as any)[k])
      && typeof r.contextTokenBudget === "number" && Number.isSafeInteger(r.contextTokenBudget) && r.contextTokenBudget > 0 && r.contextTokenBudget === prepared.budget.contextTokenBudget
      && typeof r.calls === "number" && Number.isSafeInteger(r.calls) && r.calls > 0 && /^[a-f0-9]{64}$/.test(text(r.evidenceDigest, 64));
  } catch { return false; }
}
/** Literal configured overrides only. Missing catalog metadata is not API proof. */
export function configuredResponsesRoute(config: unknown, route: { provider: string; model: string }): boolean {
  const root = inputFields(config, ["models"]);
  if (root.models === undefined) return true;
  const models = inputFields(root.models, ["providers"]);
  if (models.providers === undefined) return true;
  const row = inputFields(models.providers, [route.provider])[route.provider];
  if (row === undefined) return true;
  const provider = inputFields(row, ["api", "models"]);
  let api = provider.api;
  if (provider.models !== undefined) {
    for (const row of array(provider.models, 4096)) {
      const candidate = inputFields(row, ["id"]);
      if (candidate.id === route.model) {
        const override = inputFields(row, ["api"]).api;
        if (override !== undefined) api = override;
        break;
      }
    }
  }
  return api === undefined || api === "openai-responses";
}
