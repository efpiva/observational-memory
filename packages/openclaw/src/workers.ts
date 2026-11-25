import { randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import { types } from "node:util";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { NativeBinding, StageCandidateRequest } from "@efpiva/observational-memory/bridge";
import type { OmConfig } from "./config.ts";
import { PLUGIN_ID } from "./host/capture-data.ts";
import { selectHostProfile } from "./host/profile.ts";
import type { HostEnvironment } from "./host/profile.ts";
import type { InputManifest, PolicyBoundary, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { FinishResult, RecorderInvocation } from "@efpiva/observational-memory/recording-wire";
import { array, policyScope, scope } from "@efpiva/observational-memory/recording-wire";
import { prepareStageArguments } from "./workers-schema.ts";
import { canonical, correlatePreparedInput, inputFields, observePreparedInput } from "./worker-input.ts";
import type { PreparedInputReceipt, PreparedObservation } from "./worker-input.ts";
import type { SessionScopeAccess } from "./host/session-access.ts";
import { captureMaintenanceRequest } from "@efpiva/observational-memory/maintenance-candidate";
import type { MaintenanceCandidateRequest, MaintenanceCandidateResult } from "@efpiva/observational-memory/maintenance-candidate";
import type { MaintenanceFinishResult, MaintenanceRecorderInvocation } from "@efpiva/observational-memory/maintenance-recording-wire";
import { createMaintenanceInputLedger, MAINTENANCE_INPUT_LIMITS } from "./maintenance-worker-input.ts";
import type { MaintenanceAccountingReceipt } from "./maintenance-worker-input.ts";
import { createMaintenanceTools } from "./maintenance-tools.ts";
import type { MaintenanceFullRead } from "./maintenance-tools.ts";
import type { CapturedSourceHeader } from "@efpiva/observational-memory/runtime-store";
import { createResponsesEvidence, configuredResponsesRoute } from "./responses-evidence.ts";
import type { ResponsesReceipt } from "./responses-evidence.ts";
import { installedDisclosureRequest } from "./policy/installed-observer-binding.ts";
import type { InstalledCandidate } from "./policy/installed-observer-binding.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import type { CaptureHost } from "./host/accepted-capture.ts";
import { prepareSessionHistoricalObserverAuthority } from "./host/session-history-observer.ts";
import { prepareSessionOwnerOrientationAuthority } from "./host/session-owner-orientation.ts";

type Facade = Record<string, any>;
export const STAGE_TOOL_NAMES = Object.freeze(["validate_source_entry_ids", "record_observations", "validate_supporting_observation_ids", "record_reflections"]);
export const MAINTENANCE_TOOL_NAMES = Object.freeze(["search_memory", "read_memory", "validate_observation_maintenance", "record_observation_maintenance", "validate_reflection_maintenance", "record_reflection_maintenance"]);
export interface NativeStageHost {
  /** Profile facade only. Capture these functions with their actual host receivers. */
  readonly profileApi: unknown;
  readonly currentConfig: () => unknown | Promise<unknown>;
  readonly resolveAgentWorkspaceDir: (config: any, agentId: string) => string;
  readonly resolveDefaultModelForAgent: (params: { cfg: any; agentId: string }) => unknown;
  readonly runEmbeddedAgent: (params: NativeStageParams) => Promise<unknown>;
}
/** Structural public-SDK surface. No private host modules are imported. */
export interface NativeStageParams {
  agentId: string; sessionId: string; runId: string; sessionKey: string;
  sessionPersistence: "detached";
  workspaceDir: string; config: any;
  prompt: string; extraSystemPrompt: string; abortSignal: AbortSignal;
  provider?: string; model?: string; modelFallbacksOverride: string[];
  promptMode: "minimal"; blindPrompt: true; disableMessageTool: true; codeModeOverride: false;
  toolsAllow: string[]; toolExecutionAllow: string[];
  toolBindings: Readonly<Record<string, unknown>>;
  disableTrajectory: true; retryConnectionErrors: false; retryTransientErrors: false;
  terminalReplyExpectation: "optional"; timeoutMs: number; lane: string; trigger: "manual";
  thinkLevel?: "off"; reasoningLevel?: "off"; streamParams?: { maxTokens: number };
  onAssistantMessageStart: () => void;
  onAutoCompactionSucceeded: (count: number) => void;
}
export interface StageToolContext {
  agentId?: string; sessionId?: string; sessionKey?: string; runId?: string;
  toolBindings?: Readonly<Record<string, unknown>>;
}
export interface NativeStageTool {
  name: string; label: string; description: string; parameters: Readonly<Record<string, unknown>>;
  prepareArguments: (args: unknown) => Record<string, unknown>;
  execute: (toolCallId: string, args: unknown, signal?: AbortSignal) => Promise<{
    content: { type: "text"; text: string }[]; details: unknown;
  }>;
}
export const WORKER_CODES = Object.freeze(["CONVERSATION_ACCESS_REQUIRED", "INVALID_CONFIGURATION", "INVALID_REQUEST", "CANDIDATE_REFUSED", "RECORDER_REFUSED", "POLICY_REFUSED", "CANCELLED", "TIMEOUT", "DISPOSED", "TURN_LIMIT", "TOOL_LIMIT", "NATIVE_FAILURE", "UNCLEAN_TERMINAL", "UNSUPPORTED_INPUT", "REJECTED_SUBMISSION"] as const);
export type WorkerCode = typeof WORKER_CODES[number];
export type NativeStageResult = { readonly status: "error"; readonly code: WorkerCode } | {
  readonly status: "finished";
  readonly result: FinishResult;
  readonly inputAccounting: "host_reported_prepared_input";
  readonly tokenFit: "native_pre_prompt_estimate";
  readonly preparedInput: PreparedInputReceipt;
  readonly responses: ResponsesReceipt;
};
export type NativeMaintenanceResult = { readonly status: "error"; readonly code: WorkerCode } | {
  readonly status: "finished"; readonly result: MaintenanceFinishResult;
  readonly inputAccounting: "invocation_delivered_input"; readonly tokenFit: "retrospective_profile_acceptance";
  readonly preparedInput: PreparedInputReceipt; readonly accounting: MaintenanceAccountingReceipt;
  readonly responses: ResponsesReceipt;
  readonly deliveredManifest: InputManifest; readonly fullReads: readonly MaintenanceFullRead[];
  readonly sourceHeaders: readonly CapturedSourceHeader[];
};
type WorkerResult = NativeStageResult | NativeMaintenanceResult;
export interface NativeStageOptions {
  readonly route?: { readonly provider: string; readonly model: string };
  readonly signal?: AbortSignal;
}
const failure = (code: WorkerCode): NativeStageResult => Object.freeze({ status: "error", code });
function sameScope(a: PolicyScope, b: PolicyScope): boolean {
  return JSON.stringify(scope(a, false)) === JSON.stringify(scope(b, false));
}
function data(value: unknown, maxKeys = Infinity): Facade {
  if (!value || typeof value !== "object" || Array.isArray(value) || types.isProxy(value)) throw new Error("INVALID_RESULT");
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && proto !== Object.prototype) throw new Error("INVALID_RESULT");
  const result: Facade = Object.create(null);
  const keys = Reflect.ownKeys(value);
  if (keys.length > maxKeys) throw new Error("INVALID_RESULT");
  for (const key of keys) {
    if (typeof key !== "string" || key.length > 128) throw new Error("INVALID_RESULT");
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (!d || !("value" in d)) throw new Error("INVALID_RESULT");
    result[key] = d.value;
  }
  return result;
}
/** Source pin run/terminal-resolution.ts:503-512,649-695; terminal-preparation.ts:332.
 * Require the producer's explicit stop/finish agreement, not just wrapper resolution.
 * Future/absent classifications are intentionally not treated as successful.
 */
function terminal(result: unknown, runId: string, sourceSessionId: string, maxTurns: number): "clean" | "unsupported" | "failure" {
  try {
    const r = data(result), m = data(r.meta), a = data(m.agentMeta), c = data(m.completion);
    // terminal-preparation.ts:147,229-240 binds the caller run to the active
    // detached manager's effective session, not necessarily the requested UUID.
    const receipt = data(a.terminalReceipt, 32);
    const effectiveSessionId = text(a.sessionId, 1024);
    if (text(receipt.runId, 1024) !== runId || text(receipt.sessionId, 1024) !== effectiveSessionId || effectiveSessionId === sourceSessionId) return "failure";
    if (!["completed", "stop", "end_turn"].includes(m.stopReason) || c.stopReason !== m.stopReason || c.finishReason !== m.stopReason) return "failure";
    // incomplete-turn-resolution.ts:318 and attempt-terminal-evidence.ts:50
    // mark replayInvalid for potential tool side effects, including successful
    // plugin calls. It is not a failed-result bit or permission to replay. Actual
    // errors, compaction, continuation and local recorder rejection stay fenced.
    if (m.aborted !== false || typeof m.replayInvalid !== "boolean" || m.livenessState !== "working") return "failure";
    for (const key of ["error", "timeoutPhase", "failureSignal", "terminalToolFailure", "continuationPending", "yieldAcknowledgment", "modelFallbackStopReason", "agentHarnessResultClassification"]) if (m[key] !== undefined) return "failure";
    if ([m.yielded, c.refusal, a.codeModeEngaged].some(v => v !== undefined && v !== false) || a.providerRefusal !== undefined) return "failure";
    if (m.pendingToolCalls !== undefined && array(m.pendingToolCalls, 128).length !== 0) return "failure";
    if (a.assistantTurns !== undefined && (!Number.isSafeInteger(a.assistantTurns) || a.assistantTurns < 1 || a.assistantTurns > maxTurns)) return "failure";
    if (m.toolSummary !== undefined && data(m.toolSummary).unresolvedError !== undefined) return "failure";
    if (m.executionTrace !== undefined) {
      const trace = data(m.executionTrace);
      if ((trace.fallbackUsed !== undefined && trace.fallbackUsed !== false) || trace.providerPolicyRetry !== undefined) return "failure";
      if (trace.attempts !== undefined && array(trace.attempts, 128).some(v => data(v).result !== "success")) return "failure";
    }
    if (a.fallbackAttempts !== undefined && array(a.fallbackAttempts, 128).length !== 0) return "failure";
    if (r.payloads !== undefined && array(r.payloads, 128).some(v => { const p = data(v); return p.isError !== undefined && p.isError !== false; })) return "failure";
    const cm = m.contextManagement === undefined ? {} : data(m.contextManagement);
    for (const n of [a.compactionCount, cm.sessionCompactions, cm.lastTurnCompactions]) {
      if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) return "failure";
      if (n > 0) return "unsupported";
    }
    for (const b of [cm.preflightCompactionApplied, cm.postCompactionContextInjected]) {
      if (b !== undefined && typeof b !== "boolean") return "failure";
      if (b === true) return "unsupported";
    }
    return "clean";
  } catch { return "failure"; }
}

const refuseInstalled = (): never => { throw Error("OM_INSTALLED_OBSERVER_UNAVAILABLE"); };
type InstalledObserverPayload = Readonly<{
  candidate: InstalledCandidate; request: ReturnType<typeof installedDisclosureRequest>;
  policy: PolicyBoundary; signal: AbortSignal; live(): void; configuration: string;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
}>;
const installedIssuer = Symbol("installed-observer-preparation");
let consumeInstalledObserver: (ticket: PreparedInstalledObserver) => InstalledObserverPayload;
/** The only public operation narrows an unused ticket. Redemption is lexical,
 * non-virtual and colocated with the fixed worker, never a caller callback. */
class PreparedObserver {
  #payload: InstalledObserverPayload | undefined;
  constructor(token: symbol, payload: InstalledObserverPayload) {
    if (token !== installedIssuer) throw Error("OM_INSTALLED_OBSERVER_UNAVAILABLE");
    this.#payload = payload; Object.freeze(this);
  }
  dispose() {
    const payload = this.#payload; this.#payload = undefined;
    payload?.policy.dispose();
  }
  static {
    consumeInstalledObserver = ticket => {
      if (!ticket || typeof ticket !== "object" || !(#payload in ticket) || !(ticket instanceof PreparedObserver)) return refuseInstalled();
      const payload = ticket.#payload; ticket.#payload = undefined;
      if (!payload) return refuseInstalled();
      try { payload.live(); return payload; }
      catch (error) { payload.policy.dispose(); throw error; }
    };
  }
}
Object.freeze(PreparedObserver.prototype); Object.freeze(PreparedObserver);
export type PreparedInstalledObserver = PreparedObserver;

/** First real issuer: sealed historical whole/fragment work. Only trusted
 * preparation dependencies enter here, never a candidate or caller grant. */
export async function prepareSessionInstalledObserver(input: Parameters<typeof prepareSessionHistoricalObserverAuthority>[0] & {
  readonly config: OmConfig; readonly host: CaptureHost; readonly signal: AbortSignal; readonly environment?: HostEnvironment;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  loadSelection: Parameters<typeof prepareSessionOwnerOrientationAuthority>[0]["loadSelection"];
  loadCandidate(): Promise<Pick<NativeBinding, "prepareInstalledObserverCandidate">>;
}): Promise<Readonly<{ kind: "prepared"; prepared: PreparedInstalledObserver }> | Readonly<{ kind: "no_model"; reason: string }>> {
  const source = await prepareSessionHistoricalObserverAuthority(input); input.live();
  if (source.unit.kind !== "whole" && source.unit.kind !== "fragment") return Object.freeze({ kind: "no_model", reason: source.unit.kind });
  const unit = source.unit;
  const owner = await prepareSessionOwnerOrientationAuthority(input); input.live();
  const config = input.config;
  // Named overrides still require an exact allowed-model resolver adapter.
  if (!config.enabled || !config.worker || config.observer.model !== null || config.observer.instructions !== "") return refuseInstalled();
  const workerId = config.worker.agentId;
  function modelLive() {
    input.live();
    const cfg = input.host.currentConfig();
    const plugins = inputFields(cfg, ["plugins"]).plugins, entries = inputFields(plugins, ["entries"]).entries;
    const plugin = inputFields(entries, [PLUGIN_ID])[PLUGIN_ID], hooks = inputFields(plugin, ["hooks"]).hooks;
    if (inputFields(hooks, ["allowConversationAccess"]).allowConversationAccess !== true) return refuseInstalled();
  }
  async function route() {
    const cfg = await input.host.currentConfig(); input.live();
    const selected = selectHostProfile({ ...input.host.profileApi as object, config: cfg }, config.worker!, input.environment);
    if (selected.status !== "selected" || selected.worker.agentId !== workerId) return refuseInstalled();
    const api = input.host.profileApi as { runtime: { modelConfig: { resolveDefaultModelForAgent(p: unknown): unknown } } };
    const resolver = api.runtime.modelConfig;
    const raw = await resolver.resolveDefaultModelForAgent({ cfg, agentId: workerId }); input.live();
    const r = plainData(raw, ["provider", "model"]), result = Object.freeze({ provider: text(r.provider, 1024), model: text(r.model, 1024) });
    modelLive();
    if (!configuredResponsesRoute(cfg, result)) return refuseInstalled();
    return result;
  }
  const selectedRoute = await route(); input.live();
  const native = await input.loadCandidate(); input.live();
  const preparedCandidate = await native.prepareInstalledObserverCandidate({ stage: "installed_observer", expected: owner.expected,
    scope: unit.sources[0].scope, sources: unit.sources, ownerOrientation: owner.orientation,
    provenance: { kind: "historical_snapshot", acceptance: "acceptance_unknown" }, classificationMode: "not_configured", maxOutputBytes: 2 * 1024 * 1024 });
  input.live();
  if (preparedCandidate.status !== "candidate" || preparedCandidate.wireVersion !== 2) return refuseInstalled();
  function freeze<T>(value: T): T {
    if (value && typeof value === "object") { Object.values(value).forEach(freeze); Object.freeze(value); }
    return value;
  }
  const candidate = freeze(structuredClone(preparedCandidate));
  if (!source.sourceAuthorityDigest) return refuseInstalled();
  const request = installedDisclosureRequest(candidate, { agentId: workerId, ...selectedRoute }, source.sourceAuthorityDigest);
  const expected = canonical(request), scope = candidate.recorderRequest.scope;
  const context: PolicyContext = Object.freeze({ scope, policyRevision: input.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
  const host: PolicyHost = {
    apiVersion: 3, installedObserverDisclosureVersion: 1,
    resolvePolicyContext() { modelLive(); return context; },
    authorizeAccess(binding) {
      modelLive();
      return { status: canonical(binding.context) === canonical(context) && binding.request.action === "installed_observer_disclosure"
        && canonical(binding.request) === expected ? "allowed" : "denied" };
    },
    attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
    subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
  };
  const made = createPolicyBoundary(scope, host);
  if (made.status !== "allowed") return refuseInstalled();
  async function renew() {
    input.live();
    await input.current(); input.live(); // One managed session/store refresh per combined guard.
    await source.renew(); input.live();
    await owner.renew(); input.live();
    if (canonical(await route()) !== canonical(selectedRoute)) return refuseInstalled();
    input.live();
  }
  const policy = Object.freeze<PolicyBoundary>({
    async guard(request, effect) {
      return input.supervise(() => made.value.guard(request, async access => {
        await renew(); input.live();
        const result = await effect(access);
        await renew(); input.live(); return result;
      }));
    },
    admitClassification: async () => ({ status: "denied" as const, code: "policy_denied" as const }),
    expose: async () => ({ status: "denied" as const, code: "policy_denied" as const }),
    resolveStorage: async () => ({ status: "denied" as const, code: "storage_denied" as const }),
    dispose() { made.value.dispose(); },
  });
  try {
    await renew(); input.live();
    const payload: InstalledObserverPayload = Object.freeze({ candidate, request, policy, signal: input.signal,
      live: modelLive, configuration: JSON.stringify(config), supervise: operation => input.supervise(operation) });
    return Object.freeze({ kind: "prepared", prepared: new PreparedObserver(installedIssuer, payload) });
  } catch (error) { policy.dispose(); throw error; }
}

/** Thin native invocation owner. It neither admits source work nor persists drafts. */
export function createNativeStageWorkers(input: {
  readonly host: NativeStageHost; readonly config: OmConfig;
  readonly binding: Pick<NativeBinding, "prepareStageCandidate" | "createRecorder"> & Partial<Pick<NativeBinding, "prepareMaintenanceCandidate" | "createMaintenanceRecorder">>;
  readonly signal: AbortSignal; readonly environment?: HostEnvironment;
  readonly timeoutMs?: number;
}) {
  const { config, signal, environment } = input;
  const currentConfig = input.host.currentConfig, resolveWorkspace = input.host.resolveAgentWorkspaceDir;
  const runNative = input.host.runEmbeddedAgent, profileApi = input.host.profileApi as Facade;
  const prepareCandidate = input.binding.prepareStageCandidate.bind(input.binding), createRecorder = input.binding.createRecorder.bind(input.binding);
  const timeoutMs = input.timeoutMs ?? 60000;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 300000) throw new Error("OM_INVALID_CONFIGURATION");
  let disposed = false;
  type Invocation = {
    readonly id: string; readonly key: string; readonly controller: AbortController;
    readonly mode: "extraction" | "maintenance";
    admission: boolean; reason?: WorkerCode; recorder?: RecorderInvocation | MaintenanceRecorderInvocation;
    ledger?: ReturnType<typeof createMaintenanceInputLedger>; maintenance?: ReturnType<typeof createMaintenanceTools>;
    observation?: PreparedObservation; route?: { provider: string; model: string };
    responses?: ReturnType<typeof createResponsesEvidence>;
    candidate?: Extract<Awaited<ReturnType<typeof prepareCandidate>>, { status: "candidate" }> | InstalledCandidate | Extract<MaintenanceCandidateResult, { status: "candidate" }>;
    readonly issued: Set<Promise<unknown>>;
    rejection: number; repaired: number; toolCalls: number;
    close: (reason?: WorkerCode) => void;
  };
  const invocations = new Map<string, Invocation>();
  const runs = new Set<Promise<WorkerResult>>();
  const toolOptions = Object.freeze({ optional: true as const, names: Object.freeze([...STAGE_TOOL_NAMES,...MAINTENANCE_TOOL_NAMES]) });
  function inputObserver(event: unknown, context: unknown): void {
    let inv: Invocation | undefined;
    try {
      // Route before inspecting content. Foreign and closed events cannot read it.
      const run = inputFields(event, ["runId"]).runId;
      if (typeof run !== "string" || run.length > 128) return;
      inv = invocations.get(run);
      if (!inv?.admission || !inv.candidate) return;
      const ctx = inputFields(context, ["agentId", "sessionId", "sessionKey"]);
      if (ctx.agentId !== config.worker?.agentId || ctx.sessionId !== inv.id || ctx.sessionKey !== inv.key
        || inputFields(event, ["sessionId"]).sessionId !== inv.id) return;
    } catch { return; }
    try {
      const observed = observePreparedInput(event, inv.candidate!, inv.route);
      if (inv.observation && inv.observation.observationHash !== observed.observationHash) { inv.close("UNSUPPORTED_INPUT"); return; }
      inv.ledger?.initial(event,observed);
      inv.observation ??= observed;
    } catch {
      // Notification is not a blocking pre-provider gate. This closes only our
      // admission and requests native abort; publication remains withheld.
      inv.close("UNSUPPORTED_INPUT");
    }
  }
  function ownedMessage(event: unknown, context: unknown): void {
    let inv: Invocation | undefined;
    try {
      const ctx = inputFields(context,["agentId","sessionKey"]);
      if (ctx.agentId !== config.worker?.agentId || typeof ctx.sessionKey !== "string") return;
      inv = [...invocations.values()].find(i => i.key === ctx.sessionKey && i.mode === "maintenance");
      if (!inv?.admission || !inv.ledger) return;
    } catch { return; }
    try { inv.ledger.message(event); } catch { inv.close("UNSUPPORTED_INPUT"); }
  }
  function modelObserver(event: unknown, context: unknown, end: boolean): void {
    let inv: Invocation | undefined;
    try {
      const ctx = inputFields(context,["agentId","sessionKey","sessionId","runId"]);
      if (ctx.agentId !== config.worker?.agentId || typeof ctx.runId !== "string") return;
      inv = invocations.get(ctx.runId);
      if (!inv?.admission || !inv.responses || ctx.sessionKey !== inv.key || ctx.sessionId !== inv.id) return;
      const identity = inputFields(event,["runId","sessionKey","sessionId"]);
      if (identity.runId !== inv.id || identity.sessionKey !== inv.key || identity.sessionId !== inv.id) return;
    } catch { return; }
    try {
      const ctx = inputFields(context,["modelProviderId","modelId","contextTokenBudget"]);
      const route = inputFields(event,["provider","model","contextTokenBudget"]);
      if (ctx.modelProviderId !== route.provider || ctx.modelId !== route.model || ctx.contextTokenBudget !== route.contextTokenBudget) { inv.close("UNSUPPORTED_INPUT"); return; }
      inv.responses!.model(event,end); inv.ledger?.model(event,end);
    } catch { inv.close("UNSUPPORTED_INPUT"); }
  }
  function toolFactory(ctx: StageToolContext): NativeStageTool[] | null {
    // These are host-stamped facts, never derived from model arguments.
    let inv: Invocation | undefined;
    try {
      const binding = plainData(ctx.toolBindings?.[PLUGIN_ID], ["invocationId"]);
      inv = invocations.get(binding.invocationId as string);
      if (!inv || !inv.admission || !inv.candidate || ctx.agentId !== config.worker?.agentId || ctx.sessionId !== inv.id || ctx.runId !== inv.id || ctx.sessionKey !== inv.key) return null;
    } catch { return null; }
    const owner = inv;
    return owner.candidate!.tools.map(descriptor => {
      const recording = ["record_observations", "record_reflections", "record_observation_maintenance", "record_reflection_maintenance"].includes(descriptor.name);
      function entry() {
        if (!owner.admission || owner.controller.signal.aborted || disposed) throw new Error("om_worker_closed");
      }
      function prepare(args: unknown) {
        entry();
        try { return prepareStageArguments(descriptor.inputSchema, args); }
        catch { if (recording) owner.rejection++; throw new Error("invalid_tool_arguments"); }
      }
      return {
        name: descriptor.name, label: descriptor.name, description: descriptor.description, parameters: descriptor.inputSchema,
        prepareArguments: prepare,
        execute(callId, args, toolSignal) {
          // Execute is independently fenced even if a host retains an old tool or bypasses prepareArguments.
          let captured: Record<string, unknown>;
          try { captured = prepare(args); owner.ledger?.claim(callId,descriptor.name,captured); }
          catch (error) { if (owner.ledger) owner.close("UNSUPPORTED_INPUT"); return Promise.reject(error); }
          if (toolSignal?.aborted) { owner.close("CANCELLED"); return Promise.reject(new Error("om_worker_closed")); }
          if (++owner.toolCalls > Math.min(config.work.maxModelTurns * 128, 4096)) {
            owner.close("TOOL_LIMIT"); return Promise.reject(new Error("om_worker_closed"));
          }
          const stop = () => owner.close("CANCELLED");
          toolSignal?.addEventListener("abort", stop, { once: true });
          const startRejection = owner.rejection;
          const operation = (async () => {
            try {
              if (owner.maintenance && descriptor.name === "search_memory") {
                const read = await owner.maintenance.search(captured);
                return await owner.maintenance.deliver(callId,descriptor.name,read.value,read.manifest);
              }
              if (owner.maintenance && descriptor.name === "read_memory") {
                const read = await owner.maintenance.read(captured);
                return await owner.maintenance.deliver(callId,descriptor.name,read.value,read.manifest,read.facts,read.sources);
              }
              const result = recording ? await owner.recorder!.submit(JSON.stringify(captured))
                : await owner.recorder!.preflight(captured.ids as string[]);
              if (recording) {
                if (result.status === "error") owner.rejection++;
                else if (startRejection === owner.rejection) owner.repaired = owner.rejection;
              }
              if (owner.reason || owner.controller.signal.aborted) throw new Error("om_worker_closed");
              // Only validated fixed Rust replies, never argument or provider text.
              const feedback = JSON.stringify(result);
              if (owner.maintenance) return await owner.maintenance.deliver(callId,descriptor.name,result);
              return { content: [{ type: "text" as const, text: feedback }], details: result };
            } catch {
              if (recording) owner.rejection++;
              if (owner.ledger) owner.close("UNSUPPORTED_INPUT");
              throw new Error(owner.reason ? "om_worker_closed" : "om_worker_tool_failed");
            } finally { toolSignal?.removeEventListener("abort", stop); }
          })();
          owner.issued.add(operation);
          void operation.then(() => owner.issued.delete(operation), () => owner.issued.delete(operation));
          return operation;
        },
      };
    });
  }
  async function perform(request: StageCandidateRequest | MaintenanceCandidateRequest | undefined, authority: PolicyBoundary | SessionScopeAccess, options: NativeStageOptions, mode: "extraction" | "maintenance", installed?: InstalledObserverPayload): Promise<WorkerResult> {
    const id = randomUUID(), key = `agent:${config.worker?.agentId}:om-worker:${id}`, controller = new AbortController();
    let ownedPolicy: PolicyBoundary | undefined = installed?.policy;
    let capturedMaintenance: MaintenanceCandidateRequest | undefined;
    const inv: Invocation = { id, key, controller, mode, admission: false, issued: new Set(), rejection: 0, repaired: 0, toolCalls: 0,
      close(reason) {
        inv.admission = false;
        if (reason) { inv.reason ??= reason; if (!installed) inv.recorder?.abandon(); controller.abort(); }
      } };
    invocations.set(id, inv);
    const shutdown = () => inv.close(disposed ? "DISPOSED" : "CANCELLED"), cancel = () => inv.close("CANCELLED");
    signal.addEventListener("abort", shutdown, { once: true }); options.signal?.addEventListener("abort", cancel, { once: true });
    const revoke = () => inv.close("POLICY_REFUSED");
    installed?.signal.addEventListener("abort", revoke, { once: true });
    const deadline = setTimeout(() => inv.close("TIMEOUT"), timeoutMs);
    try {
      if (disposed || signal.aborted) shutdown();
      if (options.signal?.aborted) cancel();
      if (installed?.signal.aborted) revoke();
      if (inv.reason) return failure(inv.reason);
      // The real constructor snapshots request synchronously before its first await.
      let candidatePending: Promise<NonNullable<Invocation["candidate"]> | { status: "error" }>;
      if (installed) candidatePending = Promise.resolve(installed.candidate);
      else if (mode === "maintenance") {
        if (!input.binding.prepareMaintenanceCandidate || !input.binding.createMaintenanceRecorder) return failure("INVALID_CONFIGURATION");
        try {
          capturedMaintenance = captureMaintenanceRequest(request as MaintenanceCandidateRequest);
          if (!sameScope(policyScope(scope(capturedMaintenance.snapshot.scope,true)),policyScope(scope((authority as SessionScopeAccess).scope,true)))) return failure("POLICY_REFUSED");
        } catch { return failure("INVALID_REQUEST"); }
        candidatePending = input.binding.prepareMaintenanceCandidate(capturedMaintenance);
      } else candidatePending = prepareCandidate(request as StageCandidateRequest);
      let route: { provider: string; model: string } | undefined = installed && { provider: installed.request.disclosure.worker.provider, model: installed.request.disclosure.worker.model };
      try {
        if (options.route !== undefined) {
          if (installed) return failure("INVALID_REQUEST");
          const r = plainData(options.route, ["provider", "model"]);
          route = { provider: text(r.provider, 1024), model: text(r.model, 1024) };
        }
      } catch { await candidatePending; return failure("INVALID_REQUEST"); }
      const candidate = await candidatePending;
      if (inv.reason) return failure(inv.reason);
      if (candidate.status !== "candidate") return failure("CANDIDATE_REFUSED");
      // Owner prior memory needs a separate disclosure grant. The existing
      // source-only manifest cannot authorize it, even for an empty selection.
      if (installed ? candidate !== installed.candidate || candidate.wireVersion !== 2 || !("ownerOrientationBinding" in candidate)
        : candidate.wireVersion !== 1 || "ownerOrientationBinding" in candidate) return failure("CANDIDATE_REFUSED");
      if (installed && (config.worker?.agentId !== installed.request.disclosure.worker.agentId || JSON.stringify(config) !== installed.configuration)) return failure("INVALID_CONFIGURATION");
      inv.candidate = candidate;
      const boundScope = policyScope(scope(candidate.recorderRequest.scope, false));
      const stageConfig = config[candidate.stage === "observation_maintenance" ? "observationMaintenance" : candidate.stage === "reflection_maintenance" ? "reflectionMaintenance" : candidate.stage];
      if (!config.enabled || !config.worker || !config.worker.sourceAgentIds.includes(boundScope.agentId)
        || stageConfig.instructions !== "" || (stageConfig.model !== null && !route)) return failure("INVALID_CONFIGURATION");
      const manifest: InputManifest = Object.freeze(candidate.inputInventory.map(({ role, ...rest }) => Object.freeze({ kind: role, ...rest })));
      const scoped = mode === "maintenance" ? authority as SessionScopeAccess : undefined;
      const policy = scoped ? (ownedPolicy = scoped.createStagePolicy(manifest)) : authority as PolicyBoundary;
      if (scoped && capturedMaintenance && "references" in candidate.recorderRequest) {
        inv.ledger = createMaintenanceInputLedger({ body: candidate.body, tools: candidate.tools, maxTurns: config.work.maxModelTurns });
        inv.maintenance = createMaintenanceTools({ request: capturedMaintenance, candidate: candidate as Extract<MaintenanceCandidateResult,{ status: "candidate" }>,
          access: scoped, ledger: inv.ledger, current() { if (!inv.admission || inv.reason || controller.signal.aborted || disposed) throw new Error("om_worker_closed"); },
          recorder: () => inv.recorder as MaintenanceRecorderInvocation,
          maxSearchCalls: config.maintenance.search.maxCalls, maxSearchResults: config.maintenance.search.maxResults });
      }
      const modelRequest = installed?.request ?? Object.freeze({ action: "model_request" as const, manifest });
      const guarded = await policy.guard(modelRequest, async access => {
        if (!sameScope(boundScope, access.context.scope)) return failure("POLICY_REFUSED");
        if (inv.reason) return failure(inv.reason);
        const created = mode === "maintenance"
          ? await input.binding.createMaintenanceRecorder!(candidate.recorderRequest as Extract<MaintenanceCandidateResult,{ status: "candidate" }>["recorderRequest"])
          : await createRecorder(candidate.recorderRequest as Extract<Awaited<ReturnType<typeof prepareCandidate>>,{ status: "candidate" }>["recorderRequest"]);
        if (created.status !== "created") return failure(inv.reason ?? "RECORDER_REFUSED");
        inv.recorder = created.recorder;
        if (inv.reason) { created.recorder.abandon(); return failure(inv.reason); }
        // Refresh after asynchronous recorder creation, not from registration-time config.
        const current = await currentConfig();
        if (inv.reason) return failure(inv.reason);
        try {
          const plugins = inputFields(current, ["plugins"]).plugins;
          const entries = inputFields(plugins, ["entries"]).entries;
          const plugin = inputFields(entries, [PLUGIN_ID])[PLUGIN_ID];
          const hooks = inputFields(plugin, ["hooks"]).hooks;
          if (inputFields(hooks, ["allowConversationAccess"]).allowConversationAccess !== true) return failure("CONVERSATION_ACCESS_REQUIRED");
        } catch { return failure("CONVERSATION_ACCESS_REQUIRED"); }
        const selected = selectHostProfile({ ...profileApi, config: current }, config.worker!, environment);
        if (selected.status !== "selected") return failure("INVALID_CONFIGURATION");
        try {
          if (!route) {
            const ref = plainData(await input.host.resolveDefaultModelForAgent({ cfg: current, agentId: selected.worker.agentId }), ["provider", "model"]);
            route = { provider: text(ref.provider, 1024), model: text(ref.model, 1024) };
          }
          if (!configuredResponsesRoute(current, route)) return failure("INVALID_CONFIGURATION");
        } catch { return failure("INVALID_CONFIGURATION"); }
        if (inv.reason) return failure(inv.reason);
        inv.route = route;
        inv.responses = createResponsesEvidence({ agentId: selected.worker.agentId, runId: id, sessionId: id, sessionKey: key }, route, config.work.maxModelTurns);
        const workspaceDir = resolveWorkspace(current, selected.worker.agentId);
        if (typeof workspaceDir !== "string" || !isAbsolute(workspaceDir) || workspaceDir.includes("\0")) return failure("INVALID_CONFIGURATION");
        if (inv.maintenance) {
          // Refuse host pruning/extra replay modes rather than treating post-sanitization observations as raw output.
          const agents = inputFields(current,["agents"]).agents;
          const defaults = inputFields(agents,["defaults"]).defaults;
          const entries = inputFields(agents,["entries"]).entries;
          const workerSettings = inputFields(entries,[selected.worker.agentId])[selected.worker.agentId];
          for (const settings of [defaults,workerSettings]) if (settings !== undefined) {
            const pruning = inputFields(settings,["contextPruning"]).contextPruning;
            if (pruning !== undefined && inputFields(pruning,["mode"]).mode !== "off") return failure("INVALID_CONFIGURATION");
          }
          inv.admission = true;
          await inv.maintenance.initial();
          if (inv.reason) return failure(inv.reason);
        }
        inv.route = route;
        if (!installed) inv.admission = true;
        const names = candidate.tools.map(t => t.name);
        let turns = 0, transformed = false, native: unknown;
        try {
          const dispatch = () => {
            installed?.live();
            if (inv.reason || controller.signal.aborted || disposed) throw Error("om_worker_closed");
            if (installed) inv.admission = true;
            try {
              const running = runNative({
            agentId: selected.worker.agentId, sessionId: id, runId: id, sessionKey: key, sessionPersistence: "detached",
            workspaceDir, config: current, prompt: candidate.body, extraSystemPrompt: candidate.systemPrompt,
            ...(route ?? {}), ...(inv.maintenance ? { thinkLevel: "off" as const, reasoningLevel: "off" as const, streamParams: { maxTokens: MAINTENANCE_INPUT_LIMITS.maxTokens } } : {}), modelFallbacksOverride: [], promptMode: "minimal", blindPrompt: true,
            disableMessageTool: true, codeModeOverride: false, toolsAllow: names, toolExecutionAllow: [...names],
            toolBindings: Object.freeze({ [PLUGIN_ID]: Object.freeze({ invocationId: id }) }),
            disableTrajectory: true, retryConnectionErrors: false, retryTransientErrors: false,
            // The result is a validated recorder draft, not visible prose. Skip
            // missing-answer finalization; clean terminal and input proof still apply.
            terminalReplyExpectation: "optional", timeoutMs, lane: `om-worker:${id}`, trigger: "manual", abortSignal: controller.signal,
            onAssistantMessageStart() {
              if (!inv.admission || controller.signal.aborted) return;
              // A callback cap, not proof that no additional request has started.
              if (++turns > config.work.maxModelTurns) inv.close("TURN_LIMIT");
            },
            onAutoCompactionSucceeded() {
              if (!inv.admission || controller.signal.aborted) return;
              transformed = true; inv.close("UNSUPPORTED_INPUT");
            },
              });
              // First native-settlement continuation, before post-run renewal.
              // Preserve the legacy promise path and do not abort clean completion.
              return installed ? running.finally(() => inv.close()) : running;
            } catch (error) {
              if (installed) inv.close();
              throw error;
            }
          };
          if (installed) {
            // Renewal and disclosure authorization surround the actual issue,
            // not a detached earlier permit. No await separates live and issue.
            const sent = await policy.guard(modelRequest, dispatch);
            if (sent.status !== "allowed") { inv.close("POLICY_REFUSED"); return failure(inv.reason!); }
            native = sent.value;
          } else native = await dispatch();
        } catch { inv.close("NATIVE_FAILURE"); }
        // Wrapper resolution does not prove provider termination. Close all local
        // entry points now, before settling parsing already issued through them.
        inv.close();
        await Promise.allSettled([...inv.issued]);
        if (inv.reason) return failure(inv.reason);
        const end = terminal(native, id, boundScope.sessionId, config.work.maxModelTurns);
        if (transformed || end === "unsupported") return failure("UNSUPPORTED_INPUT");
        if (end !== "clean") return failure("UNCLEAN_TERMINAL");
        if (inv.repaired !== inv.rejection) return failure("REJECTED_SUBMISSION");
        let preparedInput: PreparedInputReceipt;
        try {
          if (!inv.observation) return failure("UNSUPPORTED_INPUT");
          preparedInput = correlatePreparedInput(inv.observation, native, candidate,
            { agentId: selected.worker.agentId, runId: id, sessionId: id, sessionKey: key, workspaceDir });
        } catch { return failure("UNSUPPORTED_INPUT"); }
        let responses: ResponsesReceipt, accounting: MaintenanceAccountingReceipt | undefined;
        try {
          responses = inv.responses!.finish(native, preparedInput, turns);
          if (inv.ledger) accounting = inv.ledger.finish(native,preparedInput,responses);
        } catch { return failure("UNSUPPORTED_INPUT"); }
        const result = await created.recorder.finish("clean");
        if (inv.reason) return failure(inv.reason);
        // Reauthorize draft return as well as refreshing the original guard's
        // context. A current denial must not be hidden by an unchanged revision.
        if (inv.maintenance && accounting) {
          try {
            return await inv.maintenance.guard(() => Object.freeze({ status: "finished" as const, result: result as MaintenanceFinishResult,
              inputAccounting: "invocation_delivered_input" as const, tokenFit: "retrospective_profile_acceptance" as const, preparedInput, responses, accounting: accounting!,
              deliveredManifest: inv.maintenance!.manifest(), fullReads: inv.maintenance!.facts(), sourceHeaders: inv.maintenance!.sources() }),true);
          } catch { return failure("POLICY_REFUSED"); }
        }
        const returned = await policy.guard(modelRequest, access => {
          if (!sameScope(boundScope, access.context.scope)) return failure("POLICY_REFUSED");
          return inv.reason ? failure(inv.reason) : Object.freeze({ status: "finished" as const, result: result as FinishResult,
            inputAccounting: "host_reported_prepared_input" as const, tokenFit: "native_pre_prompt_estimate" as const, preparedInput, responses });
        });
        if (returned.status !== "allowed") { inv.close("POLICY_REFUSED"); return failure(inv.reason!); }
        return returned.value;
      });
      // guard rechecks current context after native settlement and recorder finish.
      if (guarded.status !== "allowed") { inv.close("POLICY_REFUSED"); return failure(inv.reason!); }
      return inv.reason ? failure(inv.reason) : guarded.value;
    } catch { inv.close("NATIVE_FAILURE"); return failure(inv.reason!); }
    finally {
      inv.close();
      if (!installed) inv.recorder?.abandon();
      await Promise.allSettled([...inv.issued]);
      if (installed) inv.recorder?.abandon();
      invocations.delete(id); ownedPolicy?.dispose(); clearTimeout(deadline);
      signal.removeEventListener("abort", shutdown); options.signal?.removeEventListener("abort", cancel);
      installed?.signal.removeEventListener("abort", revoke);
    }
  }
  return Object.freeze({
    toolFactory, toolOptions, inputObserver, messageObserver: ownedMessage,
    modelCallStarted: (event: unknown, context: unknown) => modelObserver(event,context,false),
    modelCallEnded: (event: unknown, context: unknown) => modelObserver(event,context,true),
    runStage(request: StageCandidateRequest, policy: PolicyBoundary, options: NativeStageOptions = {}): Promise<NativeStageResult> {
      const run = perform(request, policy, options,"extraction") as Promise<NativeStageResult>; runs.add(run);
      void run.then(() => runs.delete(run), () => runs.delete(run)); return run;
    },
    runInstalledObserver(prepared: PreparedInstalledObserver, options: Pick<NativeStageOptions, "signal"> = {}): Promise<NativeStageResult> {
      let captured: Pick<NativeStageOptions, "signal">;
      try {
        const o = plainData(options, ["signal"], ["signal"]);
        if (o.signal !== undefined && !(o.signal instanceof AbortSignal)) return Promise.resolve(failure("INVALID_REQUEST"));
        captured = Object.freeze({ signal: o.signal as AbortSignal | undefined });
      } catch { return Promise.resolve(failure("INVALID_REQUEST")); }
      let installed: InstalledObserverPayload;
      try { installed = consumeInstalledObserver(prepared); } catch { return Promise.resolve(failure("POLICY_REFUSED")); }
      // Issue inside trusted supervision; keep finally-owned joins supervised.
      let run: Promise<NativeStageResult>;
      try { run = installed.supervise(() => perform(undefined, installed.policy, captured, "extraction", installed) as Promise<NativeStageResult>); }
      catch { installed.policy.dispose(); return Promise.resolve(failure("POLICY_REFUSED")); }
      runs.add(run);
      void run.then(() => runs.delete(run), () => runs.delete(run)); return run;
    },
    runMaintenance(request: MaintenanceCandidateRequest, access: SessionScopeAccess, options: NativeStageOptions = {}): Promise<NativeMaintenanceResult> {
      const run = perform(request,access,options,"maintenance") as Promise<NativeMaintenanceResult>; runs.add(run);
      void run.then(() => runs.delete(run), () => runs.delete(run)); return run;
    },
    async dispose(): Promise<void> {
      disposed = true; for (const inv of invocations.values()) inv.close("DISPOSED");
      await Promise.allSettled([...runs]);
    },
  });
}
