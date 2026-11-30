import { randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import { types } from "node:util";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { OwnerReflectorCandidate, OwnerReflectorRecorder, OwnerReflectorFinishResult, CandidateSource, NativeBinding, StageCandidateRequest } from "@efpiva/observational-memory/bridge";
import type { OmConfig } from "./config.ts";
import { PLUGIN_ID } from "./host/capture-data.ts";
import { selectHostProfile } from "./host/profile.ts";
import type { HostEnvironment } from "./host/profile.ts";
import type { GuardRequest, InputManifest, PolicyBoundary, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { FinishResult, RecorderInvocation } from "@efpiva/observational-memory/recording-wire";
import { array, policyScope, scope } from "@efpiva/observational-memory/recording-wire";
import { prepareStageArguments } from "./workers-schema.ts";
import { canonical, candidateManifestHash, correlatePreparedInput, inputFields, inputHash, observePreparedInput } from "./worker-input.ts";
import type { PreparedInputReceipt, PreparedObservation } from "./worker-input.ts";
import type { SessionScopeAccess } from "./host/session-access.ts";
import { captureMaintenanceRequest } from "@efpiva/observational-memory/maintenance-candidate";
import type { MaintenanceCandidateRequest, MaintenanceCandidateResult } from "@efpiva/observational-memory/maintenance-candidate";
import type { MaintenanceFinishResult, MaintenanceRecorderInvocation } from "@efpiva/observational-memory/maintenance-recording-wire";
import { createMaintenanceInputLedger, MAINTENANCE_INPUT_LIMITS } from "./maintenance-worker-input.ts";
import type { MaintenanceAccountingReceipt } from "./maintenance-worker-input.ts";
import { createMaintenanceTools, immutable } from "./maintenance-tools.ts";
import type { MaintenanceFullRead } from "./maintenance-tools.ts";
import type { CapturedSourceHeader, HistoricalCommitResult, InstalledObserverSelection, MemoryRecord, ObserverInput, StageCommitResult } from "@efpiva/observational-memory/runtime-store";
import { captureRuntimeRequest, validateRuntimeReply, memoryOwnerBinding } from "@efpiva/observational-memory/runtime-store-wire";
import { createResponsesEvidence, configuredResponsesRoute, verifyResponsesReceipt } from "./responses-evidence.ts";
import type { ResponsesReceipt } from "./responses-evidence.ts";
import { installedDisclosureRequest } from "./policy/installed-observer-binding.ts";
import type { InstalledCandidate } from "./policy/installed-observer-binding.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import type { CaptureHost } from "./host/accepted-capture.ts";
import { prepareSessionHistoricalObserverAuthority } from "./host/session-history-observer.ts";
import { prepareSessionOwnerOrientationAuthority } from "./host/session-owner-orientation.ts";
import { admittedStageRecord, canonicalScope, sameScope as sameStageScope } from "./stage-publication.ts";
import { createSessionHistoryPolicy, historyHash } from "./host/session-history-policy.ts";
import { prepareSessionAcceptedDeliveryAuthority } from "./host/session-accepted-delivery.ts";
import { ACCEPTED_MESSAGE_PROFILE } from "./host/source-content.ts";
import { selectAcceptedBatchFields } from "./host/source-prepare.ts";
import { prepareSessionOwnerReflectorAuthority } from "./host/session-owner-reflector.ts";
import { reflectorDisclosureRequest } from "./policy/installed-reflector-binding.ts";
import { prepareSessionOwnerMaintenance } from "./host/session-owner-maintenance.ts";
import { createSessionOwnerIndex } from "./host/session-owner-index.ts";
import { createInstalledMaintenanceSearch } from "./installed-maintenance-search-tool.ts";
import { createInstalledMaintenanceReadTool } from "./installed-maintenance-read-tool.ts";
import { maintenanceDisclosureRequest } from "./policy/installed-maintenance-binding.ts";
import { memoryOwner } from "@efpiva/observational-memory/runtime-store-wire";
import type { OwnerMaintenanceCandidate, OwnerMaintenanceRecorder, OwnerMaintenanceFinishResult, OwnerFullReadInput } from "@efpiva/observational-memory/bridge";
import type { OwnerReflectorCommitResult } from "@efpiva/observational-memory/runtime-store";
import { finalizeOwnerMaintenanceProposal } from "@efpiva/observational-memory/owner-maintenance-finalization";
import { captureOwnerFullReads, registeredOwnerInventory, ownerReadReference } from "@efpiva/observational-memory/owner-maintenance-recording-wire";
import type { OwnerMaintenanceAttempt, OwnerMaintenanceBatch, OwnerMaintenanceOperation } from "@efpiva/observational-memory/runtime-store";

export type InstalledObserverPublicationResult =
  | Readonly<{ status: "saved" | "clean_empty" | "exclusions_only"; records: number } & (
    { source: "historical"; progress: HistoricalCommitResult } | { source: "accepted"; progress: StageCommitResult })>
  | Readonly<{ status: "no_work"; reason: string }>
  | Readonly<{ status: "refused" | "unconfirmed" }>;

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
export type NativeInstalledReflectorResult = { readonly status: "error"; readonly code: WorkerCode } | {
  readonly status: "finished"; readonly result: OwnerReflectorFinishResult;
  readonly inputAccounting: "host_reported_prepared_input"; readonly tokenFit: "native_pre_prompt_estimate";
  readonly preparedInput: PreparedInputReceipt; readonly responses: ResponsesReceipt;
};
export type NativeInstalledMaintenanceResult = {readonly status:"error";readonly code:WorkerCode} | {
  readonly status:"finished";readonly result:Extract<OwnerMaintenanceFinishResult,{status:"draft"}>;
  readonly preparedInput:PreparedInputReceipt;readonly responses:ResponsesReceipt;readonly accounting:MaintenanceAccountingReceipt;
  readonly inputAccounting:"invocation_delivered_input";readonly tokenFit:"retrospective_profile_acceptance";
  readonly fullReads:readonly OwnerFullReadInput[];
  readonly delivery:ReturnType<Awaited<ReturnType<typeof createInstalledMaintenanceReadTool>>["receipt"]>;
};
type WorkerResult = NativeStageResult | NativeMaintenanceResult | NativeInstalledReflectorResult | NativeInstalledMaintenanceResult;
export interface NativeStageOptions {
  readonly route?: { readonly provider: string; readonly model: string };
  readonly signal?: AbortSignal;
}
const failure = (code: WorkerCode): Extract<NativeStageResult, { status: "error" }> => Object.freeze({ status: "error", code });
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

/** Only trusted preparation dependencies enter here, never a source-kind
 * override, candidate or caller grant. Rust owns next-unit eligibility. */
export type InstalledObserverPreparationInput = Parameters<typeof prepareSessionHistoricalObserverAuthority>[0] & {
  readonly config: OmConfig; readonly host: CaptureHost; readonly signal: AbortSignal; readonly environment?: HostEnvironment;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  loadSelection: Parameters<typeof prepareSessionOwnerOrientationAuthority>[0]["loadSelection"];
  loadCandidate(): Promise<Pick<NativeBinding, "prepareInstalledObserverCandidate">>;
};
type InstalledObserverSource = Omit<Awaited<ReturnType<typeof prepareSessionHistoricalObserverAuthority>>, "unit"> & {
  readonly unit: Awaited<ReturnType<typeof prepareSessionHistoricalObserverAuthority>>["unit"]
    | Readonly<{ kind: "accepted"; input: ObserverInput; sources: readonly CandidateSource[] }>
    | Readonly<{ kind: Exclude<InstalledObserverSelection["status"], "ready"> }>;
};
async function prepareInstalledSource(input: InstalledObserverPreparationInput): Promise<InstalledObserverSource> {
  const accepted = await prepareSessionAcceptedDeliveryAuthority(input); input.live();
  const prepared = accepted.preparation;
  if (prepared.status !== "ready") {
    if (prepared.status === "pending_history" && input.config.backfill.enabled) return prepareSessionHistoricalObserverAuthority(input);
    return Object.freeze({ unit: Object.freeze({ kind: prepared.status }), renew: async () => refuseInstalled() });
  }
  const binding = await input.loadPreparation(); input.live();
  const fields = await selectAcceptedBatchFields({
    inspectJson(request) { input.live(); return binding.inspectJson(request); },
    prepareSourceFields(request) { input.live(); return binding.prepareSourceFields(request); },
  }, ACCEPTED_MESSAGE_PROFILE, prepared.input.messages.map(m => ({ sourceId: m.binding.source.entryId, rawJson: m.rawJson })));
  input.live();
  if (fields.status !== "selected_fields" || !("renew" in accepted)) return refuseInstalled();
  await accepted.renew(); input.live();
  const scope = Object.freeze({ ...prepared.input.scope, nativeGeneration: prepared.input.scope.nativeGeneration ?? undefined });
  return Object.freeze({ expected: accepted.expected, integrityManifest: accepted.integrityManifest,
    sourceAuthorityDigest: accepted.sourceAuthorityDigest, renew: accepted.renew,
    unit: Object.freeze({ kind: "accepted", input: prepared.input, sources: Object.freeze(prepared.input.messages.map((m, i) =>
      Object.freeze({ fields: fields.sources[i], scope, source: m.binding.source, classification: Object.freeze({ kind: "not_configured" as const }) }))) }) });
}
export async function prepareSessionInstalledObserver(input: InstalledObserverPreparationInput): Promise<Readonly<{ kind: "prepared"; prepared: PreparedInstalledObserver }> | Readonly<{ kind: "no_model"; reason: string }>> {
  const source = await prepareInstalledSource(input); input.live();
  const result = await prepareSessionInstalledObserverFromSource(input, source);
  return result.kind === "prepared" ? Object.freeze({ kind: "prepared", prepared: result.prepared }) : result;
}
async function prepareSessionInstalledObserverFromSource(input: InstalledObserverPreparationInput, source: InstalledObserverSource) {
  if (source.unit.kind !== "whole" && source.unit.kind !== "fragment" && source.unit.kind !== "accepted") return Object.freeze({ kind: "no_model", reason: source.unit.kind });
  const unit = source.unit;
  const owner = await prepareSessionOwnerOrientationAuthority(input); input.live();
  if (canonical(source.expected) !== canonical(owner.expected)) return refuseInstalled();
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
    ...(unit.kind === "accepted" ? {} : { provenance: { kind: "historical_snapshot" as const, acceptance: "acceptance_unknown" as const } }),
    classificationMode: "not_configured", maxOutputBytes: 2 * 1024 * 1024 });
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
    return Object.freeze({ kind: "prepared" as const, prepared: new PreparedObserver(installedIssuer, payload), candidate, request, renew,
      async renewAfterIssue() {
        // The source cursor intentionally advanced. Recheck live authority and
        // affected owner orientation, never require the stale pre-write frontier.
        await input.current(); input.live();
        await owner.renew(); input.live();
        if (canonical(await route()) !== canonical(selectedRoute)) return refuseInstalled();
        input.live();
      } });
  } catch (error) { policy.dispose(); throw error; }
}

/** Lexical storage binding. No exported operation accepts a draft/candidate or
 * exposes a commit callback. Only the fixed composition below can reach it. */
async function publishPreparedInstalledObserver(input: InstalledObserverPreparationInput,
  source: InstalledObserverSource,
  model: { candidate: InstalledCandidate; result: NativeStageResult; renew(): Promise<void>; renewAfterIssue(): Promise<void> } | null,
): Promise<InstalledObserverPublicationResult> {
  const refuse = (): never => { throw Error("OM_INSTALLED_PUBLICATION_REFUSED"); };
  const same = (a: unknown, b: unknown) => canonical(a) === canonical(b);
  let issued = false, policy: PolicyBoundary | undefined;
  try {
    input.live();
    const unit = source.unit, expected = source.expected;
    if (!expected || !source.integrityManifest || !source.sourceAuthorityDigest
      || (unit.kind !== "whole" && unit.kind !== "fragment" && unit.kind !== "exclusions_only" && unit.kind !== "accepted")) return refuse();
    const sourceScope = unit.kind === "accepted" ? unit.input.scope : unit.input.descriptor.scope;
    const scope = Object.freeze({ ...sourceScope, nativeGeneration: sourceScope.nativeGeneration ?? undefined });
    const databasePath = input.identity.databasePath;
    const context: PolicyContext = Object.freeze({ scope, policyRevision: input.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
    if (model) {
      const { candidate, result } = model;
      if (unit.kind === "exclusions_only" || result.status !== "finished" || result.result.status !== "draft"
        || result.result.stage !== "observer" || !sameStageScope(result.result.scope, scope) || !sameStageScope(candidate.recorderRequest.scope, scope)) return refuse();
      const receipt = result.preparedInput;
      if (result.inputAccounting !== "host_reported_prepared_input" || result.tokenFit !== "native_pre_prompt_estimate"
        || receipt.profile !== "openclaw-2026.11.5-installed-observer-input-v1" || receipt.promptVersion !== candidate.promptVersion
        || receipt.manifestHash !== candidateManifestHash(candidate) || receipt.bodyHash !== inputHash(candidate.body)
        || receipt.agentId !== input.config.worker?.agentId || !verifyResponsesReceipt(result.responses, receipt, "openclaw-2026.11.5-installed-observer-input-v1")) return refuse();
      for (const record of result.result.records) {
        if (!("sources" in record) || !record.sources.length || record.sources.some(s => !unit.sources.some(v => same(v.source, s)))) return refuse();
      }
    } else if (unit.kind !== "exclusions_only" || unit.sources.length || unit.dispositions.some(d => d.disposition.kind !== "excluded")) return refuse();
    const manifest: InputManifest = Object.freeze([{ kind: "read", id: "om-installed-observer-publication-v1", scope,
      contentDigest: historyHash("om-installed-observer-publication-v1", { databasePath, expected, unit: unit.input,
        kind: unit.kind, dispositions: unit.kind === "fragment" || unit.kind === "accepted" ? null : unit.dispositions, source: source.sourceAuthorityDigest,
        // Owner orientation remains a noncitable owner binding, not historical input.
        candidate: model ? { manifest: candidateManifestHash(model.candidate), body: inputHash(model.candidate.body),
          prompt: model.candidate.promptVersion, route: model.result.status === "finished" ? [model.result.preparedInput.provider, model.result.preparedInput.model] : null } : null }),
      classification: { kind: "not_configured" } }]);
    let commitManifest: InputManifest | undefined;
    const host: PolicyHost = {
      apiVersion: 3,
      resolvePolicyContext() { input.live(); return context; },
      authorizeAccess(binding) {
        input.live();
        const r = binding.request;
        const allowed = same(binding.context, context) && (r.action === "storage_resolution" ? r.manifest.length === 0
          : r.action === "classification_admission" ? same(r.manifest, manifest) && "proposed" in r && same(r.proposed, { kind: "not_configured" })
          : r.action === "source_access" ? same(r.manifest, source.integrityManifest)
          : r.action === "commit" && !!commitManifest && same(r.manifest, commitManifest) && !("proposed" in r));
        return { status: allowed ? "allowed" : "denied" };
      },
      attachExposure: () => ({ status: "denied" }),
      resolveStorage() { input.live(); return { status: "allowed", value: { context, mode: "local_database", databasePath } }; },
      subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
    };
    const made = createPolicyBoundary(scope, host); if (made.status !== "allowed") return refuse(); policy = made.value;
    const records: MemoryRecord[] = [];
    if (model?.result.status === "finished" && model.result.result.status === "draft") {
      for (const record of model.result.result.records) {
        if (!("sources" in record)) return refuse();
        const admitted = await policy.admitClassification({ manifest, proposed: record.proposedClassification }); input.live();
        if (admitted.status !== "allowed") return refuse();
        const converted = admittedStageRecord(record, admitted.value, { kind: "observation", sources: record.sources }, record.sources.map(s => s.timestamp));
        records.push({ ...converted, metadata: { ...converted.metadata, policyRevision: input.revision } });
      }
    }
    const storage = await policy.resolveStorage(); input.live();
    if (storage.status !== "allowed" || storage.value.mode !== "local_database" || storage.value.databasePath !== databasePath) return refuse();
    const batchId = randomUUID(), base = { databasePath, scope: sourceScope, expected, batchId, records };
    // Capture the exact native request and keep its receipt type distinct. No
    // accepted dispositions, historical cursor cast or caller-supplied commit.
    const write = unit.kind === "accepted" ? (() => {
      const args = { ...base, input: unit.input }, operation = "commit_installed_observer" as const;
      return { args, captured: captureRuntimeRequest(operation, args), operation,
        issue: () => input.store.commitInstalledObserver(args) };
    })() : unit.kind === "fragment" ? (() => {
      const args = { ...base, input: unit.input }, operation = "commit_installed_historical_observer_fragment" as const;
      return { args, captured: captureRuntimeRequest(operation, args), operation,
        issue: () => input.store.commitInstalledHistoricalObserverFragment(args) };
    })() : (() => {
      const args = { ...base, input: unit.input, dispositions: unit.dispositions }, operation = "commit_installed_historical_observer" as const;
      return { args, captured: captureRuntimeRequest(operation, args), operation,
        issue: () => input.store.commitInstalledHistoricalObserver(args) };
    })();
    commitManifest = Object.freeze([...source.integrityManifest, ...manifest, { kind: "read", id: "om-installed-observer-write-v1", scope,
      contentDigest: historyHash("om-installed-observer-write-v1", write.args), classification: { kind: "not_configured" } }]);
    const permission = await policy.guard({ action: "source_access", manifest: source.integrityManifest }, () =>
      policy!.guard({ action: "commit", manifest: commitManifest! }, async () => {
        // Refresh everything after the last policy await, then issue synchronously.
        if (model) await model.renew(); else { await input.current(); input.live(); await source.renew(); }
        input.live();
        issued = true;
        const raw = await write.issue();
        const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation: write.operation } : raw), write.captured);
        if (reply.status !== "ok" || !("result" in reply)) return refuse();
        if (model) await model.renewAfterIssue(); else {
          await input.current(); input.live();
          const owner = await input.store.readMemoryOwnerBinding({ databasePath, scope: input.scope }); input.live();
          if (owner.status !== "ok" || !same(memoryOwnerBinding(owner.result, input.scope), expected)) return refuse();
        }
        input.live();
        return write.operation === "commit_installed_observer"
          ? { source: "accepted" as const, progress: reply.result as StageCommitResult }
          : { source: "historical" as const, progress: reply.result as HistoricalCommitResult };
      }));
    if (permission.status !== "allowed" || permission.value.status !== "allowed") return refuse();
    return Object.freeze({ status: unit.kind === "exclusions_only" ? "exclusions_only" : records.length ? "saved" : "clean_empty", records: records.length, ...permission.value.value });
  } catch { return Object.freeze({ status: issued ? "unconfirmed" : "refused" }); }
  finally { policy?.dispose(); }
}

/** Service-only one-wake composition. Trusted dependencies are captured by
 * SessionAccess, not supplied by a tool or accepted with a resubmitted draft. */
export async function runSessionInstalledObserverPublication(input: InstalledObserverPreparationInput,
  workers: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledObserver">,
): Promise<InstalledObserverPublicationResult> {
  try {
    const source = await prepareInstalledSource(input); input.live();
    if (source.unit.kind === "exclusions_only") return await publishPreparedInstalledObserver(input, source, null);
    if (source.unit.kind !== "whole" && source.unit.kind !== "fragment" && source.unit.kind !== "accepted") return Object.freeze({ status: "no_work", reason: source.unit.kind });
    const prepared = await prepareSessionInstalledObserverFromSource(input, source); input.live();
    if (prepared.kind !== "prepared") return Object.freeze({ status: "refused" });
    try {
      const result = await workers.runInstalledObserver(prepared.prepared); input.live();
      if (result.status !== "finished" || result.preparedInput.provider !== prepared.request.disclosure.worker.provider
        || result.preparedInput.model !== prepared.request.disclosure.worker.model) return Object.freeze({ status: "refused" });
      return await publishPreparedInstalledObserver(input, source, { candidate: prepared.candidate, result,
        renew: prepared.renew, renewAfterIssue: prepared.renewAfterIssue });
    } finally { prepared.prepared.dispose(); }
  } catch { return Object.freeze({ status: "refused" }); }
}

type InstalledReflectorPayload = Readonly<{
  candidate: OwnerReflectorCandidate; recorder: OwnerReflectorRecorder; scope: PolicyScope;
  request: ReturnType<typeof reflectorDisclosureRequest>; policy: PolicyBoundary;
  signal: AbortSignal; live(): void; configuration: string;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
}>;
const reflectorIssuer = Symbol("installed-reflector-preparation");
let consumeInstalledReflector: (ticket: PreparedInstalledReflector) => InstalledReflectorPayload;
class PreparedInstalledReflector {
  #payload: InstalledReflectorPayload | undefined;
  constructor(token: symbol, payload: InstalledReflectorPayload) {
    if (token !== reflectorIssuer) throw Error("OM_INSTALLED_REFLECTOR_UNAVAILABLE");
    this.#payload = payload; Object.freeze(this);
  }
  dispose() {
    const p = this.#payload; this.#payload = undefined;
    p?.recorder.abandon(); p?.policy.dispose();
  }
  static {
    consumeInstalledReflector = ticket => {
      if (!ticket || typeof ticket !== "object" || !(#payload in ticket) || !(ticket instanceof PreparedInstalledReflector)) throw Error("OM_INSTALLED_REFLECTOR_UNAVAILABLE");
      const p = ticket.#payload; ticket.#payload = undefined;
      if (!p) throw Error("OM_INSTALLED_REFLECTOR_UNAVAILABLE");
      try { p.live(); return p; } catch (error) { p.recorder.abandon(); p.policy.dispose(); throw error; }
    };
  }
}
Object.freeze(PreparedInstalledReflector.prototype); Object.freeze(PreparedInstalledReflector);
export type InstalledReflectorPublicationResult =
  | Readonly<{ status: "saved" | "clean_empty"; records: number; progress: OwnerReflectorCommitResult }>
  | Readonly<{ status: "no_work"; reason: "empty" | "blocked" }>
  | Readonly<{ status: "refused" | "unconfirmed" }>;
export type InstalledReflectorPreparationInput = Parameters<typeof prepareSessionOwnerOrientationAuthority>[0] & {
  readonly config: OmConfig; readonly host: CaptureHost; readonly signal: AbortSignal; readonly environment?: HostEnvironment;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  loadCandidate(): Promise<Pick<NativeBinding, "prepareInstalledReflectorCandidate">>;
};
/** One method-owned page and pair, one model invocation, at most one atomic issue.
 * No external draft, recorder, callback or policy enters this composition. */
export async function runSessionInstalledReflectorPublication(input: InstalledReflectorPreparationInput,
  workers: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledReflector">,
): Promise<InstalledReflectorPublicationResult> {
  let pair: Awaited<ReturnType<NativeBinding["prepareInstalledReflectorCandidate"]>> | undefined;
  let policy: PolicyBoundary | undefined, prepared: PreparedInstalledReflector | undefined, issued = false;
  const refuse = (): never => { throw Error("OM_INSTALLED_REFLECTOR_REFUSED"); };
  const same = (a: unknown, b: unknown) => canonical(a) === canonical(b);
  try {
    input.live();
    const config = input.config;
    const frozen = await prepareSessionOwnerReflectorAuthority(input); input.live();
    const original = frozen.protected;
    if (original.status !== "ready") return Object.freeze({ status: "no_work", reason: original.status });
    if (!config.enabled || !config.worker || config.reflector.model !== null || config.reflector.instructions !== "") return refuse();
    const owner = await prepareSessionOwnerOrientationAuthority(input); input.live();
    if (!same(owner.expected, original.page.binding)) return refuse();
    const workerId = config.worker.agentId;
    function modelLive() {
      input.live();
      const cfg = input.host.currentConfig();
      const plugins = inputFields(cfg, ["plugins"]).plugins, entries = inputFields(plugins, ["entries"]).entries;
      const plugin = inputFields(entries, [PLUGIN_ID])[PLUGIN_ID], hooks = inputFields(plugin, ["hooks"]).hooks;
      if (inputFields(hooks, ["allowConversationAccess"]).allowConversationAccess !== true) return refuse();
    }
    async function route() {
      const cfg = await input.host.currentConfig(); input.live();
      const selected = selectHostProfile({ ...input.host.profileApi as object, config: cfg }, config.worker!, input.environment);
      if (selected.status !== "selected" || selected.worker.agentId !== workerId) return refuse();
      const resolver = (input.host.profileApi as { runtime: { modelConfig: { resolveDefaultModelForAgent(p: unknown): unknown } } }).runtime.modelConfig;
      const raw = await resolver.resolveDefaultModelForAgent({ cfg, agentId: workerId }); input.live();
      const r = plainData(raw, ["provider", "model"]), result = Object.freeze({ provider: text(r.provider, 1024), model: text(r.model, 1024) });
      modelLive(); if (!configuredResponsesRoute(cfg, result)) return refuse(); return result;
    }
    const selectedRoute = await route(); input.live();
    const native = await input.loadCandidate(); input.live();
    pair = await native.prepareInstalledReflectorCandidate({ stage: "installed_reflector", expected: owner.expected,
      page: original.page, bodies: original.bodies, ownerOrientation: owner.orientation, classificationMode: "not_configured", maxOutputBytes: 2 * 1024 * 1024 });
    input.live();
    if (pair.status !== "candidate" || pair.wireVersion !== 3) return refuse();
    // Native facade already owns and validates this pair. Never clone the holder.
    const candidate = pair;
    const scope = canonicalScope(input.scope);
    const request = reflectorDisclosureRequest(candidate, scope, { agentId: workerId, ...selectedRoute });
    const context: PolicyContext = Object.freeze({ scope, policyRevision: input.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
    async function renew(afterIssue = false) {
      await input.current(); input.live();
      if (afterIssue) await frozen.renewAfterIssue(); else await frozen.renew();
      input.live(); await owner.renew(); input.live();
      if (!same(await route(), selectedRoute)) return refuse();
      modelLive();
    }
    let publicationManifest: InputManifest | undefined, commitManifest: InputManifest | undefined;
    const host: PolicyHost = {
      apiVersion: 3, installedReflectorDisclosureVersion: 1,
      resolvePolicyContext() { modelLive(); return context; },
      authorizeAccess(binding) {
        modelLive(); const r = binding.request;
        const allowed = same(binding.context, context) && (r.action === "installed_reflector_disclosure" ? same(r, request)
          : r.action === "classification_admission" ? !!publicationManifest && same(r.manifest, publicationManifest) && same(r.proposed, { kind: "not_configured" })
          : r.action === "storage_resolution" ? !!publicationManifest && r.manifest.length === 0
          : r.action === "commit" && !!commitManifest && same(r.manifest, commitManifest) && !("proposed" in r));
        return { status: allowed ? "allowed" : "denied" };
      },
      attachExposure: () => ({ status: "denied" }),
      resolveStorage() { modelLive(); return { status: "allowed", value: { context, mode: "local_database", databasePath: input.identity.databasePath } }; },
      subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
    };
    const made = createPolicyBoundary(scope, host); if (made.status !== "allowed") return refuse();
    policy = made.value;
    const workerPolicy = Object.freeze<PolicyBoundary>({
      guard: (r, effect) => input.supervise(() => made.value.guard(r, async access => {
        await renew(); input.live(); const value = await effect(access); await renew(); input.live(); return value;
      })),
      admitClassification: async () => ({ status: "denied" as const, code: "policy_denied" as const }),
      expose: async () => ({ status: "denied" as const, code: "policy_denied" as const }),
      resolveStorage: async () => ({ status: "denied" as const, code: "storage_denied" as const }),
      // Publication owns the underlying policy through confirmation.
      dispose() {},
    });
    await renew(); input.live();
    prepared = new PreparedInstalledReflector(reflectorIssuer, Object.freeze({ candidate, recorder: candidate.recorder, scope,
      request, policy: workerPolicy, signal: input.signal, live: modelLive, configuration: JSON.stringify(config), supervise: input.supervise }));
    const result = await workers.runInstalledReflector(prepared); input.live();
    if (result.status !== "finished" || result.result.status !== "draft" || result.result.stage !== "installed_reflector"
      || !same(result.result.binding, candidate.recorderRequest.binding)) return refuse();
    const receipt = result.preparedInput;
    if (result.inputAccounting !== "host_reported_prepared_input" || result.tokenFit !== "native_pre_prompt_estimate"
      || receipt.profile !== "openclaw-2026.11.5-installed-reflector-input-v1" || receipt.promptVersion !== candidate.promptVersion
      || receipt.manifestHash !== candidateManifestHash(candidate) || receipt.bodyHash !== inputHash(candidate.body)
      || receipt.agentId !== workerId || receipt.provider !== selectedRoute.provider || receipt.model !== selectedRoute.model
      || !verifyResponsesReceipt(result.responses, receipt, "openclaw-2026.11.5-installed-reflector-input-v1")) return refuse();
    publicationManifest = Object.freeze([{ kind: "read", id: "om-installed-reflector-publication-v1", scope,
      contentDigest: historyHash("om-installed-reflector-publication-v1", { page: original.page, disclosure: request.disclosure, receipt }), classification: { kind: "not_configured" } }]);
    const records: MemoryRecord[] = [];
    for (const draft of result.result.records) {
      const ids = draft.observations.map(o => {
        const h = original.page.headers[Number(o.index)];
        if (!h || h.id !== o.id || o.recordKind !== "observation") return refuse();
        return h.id;
      });
      if (!ids.length || new Set(ids).size !== ids.length) return refuse();
      const admitted = await policy.admitClassification({ manifest: publicationManifest, proposed: draft.proposedClassification }); input.live();
      if (admitted.status !== "allowed") return refuse();
      const converted = admittedStageRecord(draft, admitted.value, { kind: "reflection", observationIds: ids },
        ids.map(id => { const body = original.bodies.find(b => b.header.id === id); if (!body) return refuse(); return body.record.metadata.sourceTime; }));
      records.push({ ...converted, metadata: { ...converted.metadata, policyRevision: input.revision } });
    }
    const storage = await policy.resolveStorage(); input.live();
    if (storage.status !== "allowed" || storage.value.mode !== "local_database" || storage.value.databasePath !== input.identity.databasePath) return refuse();
    const args = { databasePath: input.identity.databasePath, scope: input.scope, input: original.page, batchId: randomUUID(), records };
    const captured = captureRuntimeRequest("commit_owner_reflector", args);
    commitManifest = Object.freeze([...publicationManifest, { kind: "read", id: "om-installed-reflector-write-v1", scope,
      contentDigest: historyHash("om-installed-reflector-write-v1", args), classification: { kind: "not_configured" } }]);
    const committed = await policy.guard({ action: "commit", manifest: commitManifest }, async () => {
      await renew(); input.live();
      issued = true;
      const raw = await input.store.commitOwnerReflector(args);
      const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation: "commit_owner_reflector" } : raw), captured);
      if (reply.status !== "ok" || !("result" in reply)) return refuse();
      await renew(true); input.live();
      return reply.result as OwnerReflectorCommitResult;
    });
    if (committed.status !== "allowed") return refuse();
    return Object.freeze({ status: records.length ? "saved" : "clean_empty", records: records.length, progress: committed.value });
  } catch { return Object.freeze({ status: issued ? "unconfirmed" : "refused" }); }
  finally { prepared?.dispose(); if (pair?.status === "candidate") pair.recorder.abandon(); policy?.dispose(); }
}
type MaintenancePrepared = Extract<Awaited<ReturnType<typeof prepareSessionOwnerMaintenance>>,{status:"prepared"}>;
type InstalledMaintenancePayload = Readonly<{
  candidate:OwnerMaintenanceCandidate;recorder:OwnerMaintenanceRecorder;scope:PolicyScope;
  request:ReturnType<typeof maintenanceDisclosureRequest>;policy:PolicyBoundary;host:PolicyHost;
  prepared:MaintenancePrepared;index:Awaited<ReturnType<typeof createSessionOwnerIndex>>;
  signal:AbortSignal;configuration:string;consumer:symbol;live():void;claim(id:string):void;quiesce():Promise<void>;dispose():void;
  supervise<T>(operation:()=>Promise<T>):Promise<T>;
}>;
const maintenanceIssuer=Symbol("installed-maintenance"),maintenanceConsumers=new WeakMap<object,symbol>();
let consumeInstalledMaintenance:(ticket:PreparedInstalledMaintenance,consumer:symbol)=>InstalledMaintenancePayload;
class PreparedInstalledMaintenance {
  #payload:InstalledMaintenancePayload|undefined;
  constructor(token:symbol,payload:InstalledMaintenancePayload){if(token!==maintenanceIssuer)throw Error("OM_INSTALLED_MAINTENANCE_REFUSED");this.#payload=payload;Object.freeze(this);}
  async dispose(){const p=this.#payload;this.#payload=undefined;try{await p?.quiesce();}finally{p?.dispose();}}
  static {consumeInstalledMaintenance=(ticket,consumer)=>{
    if(!ticket||typeof ticket!=="object"||!(#payload in ticket)||!(ticket instanceof PreparedInstalledMaintenance))throw Error("OM_INSTALLED_MAINTENANCE_REFUSED");
    const p=ticket.#payload;if(!p||p.consumer!==consumer)throw Error("OM_INSTALLED_MAINTENANCE_REFUSED");ticket.#payload=undefined;
    return p;
  };}
}
Object.freeze(PreparedInstalledMaintenance.prototype);Object.freeze(PreparedInstalledMaintenance);
export type InstalledMaintenancePreparationInput = Parameters<typeof prepareSessionOwnerMaintenance>[0] & {
  host:CaptureHost;signal:AbortSignal;environment?:HostEnvironment;
  supervise<T>(operation:()=>Promise<T>):Promise<T>;
  embeddingDependencies?:Parameters<typeof createSessionOwnerIndex>[0]["embeddingDependencies"];
};
/** Issued only by trusted attachment composition. No candidate, policy callback,
 * target route or result provider is accepted, and only this fixed worker redeems. */
export async function prepareSessionInstalledMaintenance(input:InstalledMaintenancePreparationInput,worker:object){
  const result = await prepareInstalledMaintenance(input, worker);
  return result.kind === "prepared" ? Object.freeze({ kind: "prepared" as const, prepared: result.prepared }) : result;
}
async function prepareInstalledMaintenance(input:InstalledMaintenancePreparationInput,worker:object, retain = false){
  const consumer=maintenanceConsumers.get(worker),refuse=():never=>{throw Error("OM_INSTALLED_MAINTENANCE_REFUSED");};
  if(!consumer)return refuse();
  const pair=await prepareSessionOwnerMaintenance(input);input.live();
  if(pair.status!=="prepared")return Object.freeze({kind:"no_model" as const,reason:"below_pressure"});
  const original:MaintenancePrepared=pair;
  // Publication owns the original capture beyond worker teardown. The worker
  // still closes its recorder, read adapters and all issued effects at F1.
  const prepared:MaintenancePrepared=retain ? Object.freeze({...original, dispose(){}}) : original;
  const deliveries = new Map<string, { scope: PolicyScope; request: GuardRequest }>();
  let index:Awaited<ReturnType<typeof createSessionOwnerIndex>>|undefined,policy:PolicyBoundary|undefined;
  try{
    const config=input.config,stage=config[input.recordKind==="observation"?"observationMaintenance":"reflectionMaintenance"];
    if(!config.enabled||!config.worker||stage.model!==null||stage.instructions!=="")return refuse();
    const workerId=config.worker.agentId,scope=canonicalScope(input.scope);let invocationId:string|undefined;
    function live(){input.live();const cfg=input.host.currentConfig(),plugin=inputFields(inputFields(inputFields(cfg,["plugins"]).plugins,["entries"]).entries,[PLUGIN_ID])[PLUGIN_ID];
      if(inputFields(inputFields(plugin,["hooks"]).hooks,["allowConversationAccess"]).allowConversationAccess!==true)return refuse();}
    async function route(){const cfg=await input.host.currentConfig();live();const selected=selectHostProfile({...input.host.profileApi as object,config:cfg},config.worker!,input.environment);
      if(selected.status!=="selected"||selected.worker.agentId!==workerId)return refuse();
      const resolver=(input.host.profileApi as any).runtime.modelConfig,raw=plainData(await resolver.resolveDefaultModelForAgent({cfg,agentId:workerId}),["provider","model"]);live();
      const r=Object.freeze({provider:text(raw.provider,1024),model:text(raw.model,1024)});if(!configuredResponsesRoute(cfg,r))return refuse();return r;}
    const selected=await route(),request=maintenanceDisclosureRequest(prepared.candidate,scope,{agentId:workerId,...selected});
    index=await createSessionOwnerIndex(input);live();
    const context:PolicyContext=Object.freeze({scope,policyRevision:input.revision,classificationMode:"not_configured",trustedCaller:PLUGIN_ID});
    async function sourceCurrent(bound:PolicyScope){
      live();memoryOwner(request.disclosure.identity.owner,bound);
      if(canonical(bound)!==canonical(scope)){
        const sourceScope={...bound,nativeGeneration:bound.nativeGeneration??null},args={databasePath:input.identity.databasePath,scope:sourceScope};
        const sourcePolicy=createSessionHistoryPolicy({...input,scope:sourceScope}),captured=captureRuntimeRequest("read_memory_owner_binding",args);
        await input.current();live();
        const raw=await sourcePolicy.metadata("om-installed-maintenance-source-binding-v1",args,()=>input.store.readMemoryOwnerBinding(args),"source_access");live();
        const reply=validateRuntimeReply(JSON.stringify(raw.status==="ok"?{...raw,operation:captured.operation}:raw),captured);
        if(reply.status!=="ok"||!("result" in reply)||canonical(memoryOwnerBinding(reply.result,sourceScope))!==canonical(prepared.attachment.expected))return refuse();
        await input.current();live();
      }
    }
    async function renew(){live();await input.current();live();await prepared.renew();await index!.renew();if(canonical(await route())!==canonical(selected))return refuse();live();}
    const host:PolicyHost={apiVersion:3,installedMaintenanceDisclosureVersion:1,installedMaintenanceToolDeliveryVersion:1,installedMaintenanceSearchDeliveryVersion:1,
      async resolvePolicyContext(bound){await sourceCurrent(bound);return Object.freeze({...context,scope:bound});},
      async authorizeAccess(binding){await sourceCurrent(binding.context.scope);live();const r=binding.request;
        if(binding.context.policyRevision!==input.revision||binding.context.classificationMode!=="not_configured"||binding.context.trustedCaller!==PLUGIN_ID)return {status:"denied"};
        if(r.action==="installed_maintenance_disclosure")return {status:canonical(r)===canonical(request)&&canonical(binding.context.scope)===canonical(scope)?"allowed":"denied"};
        if(r.action!=="installed_maintenance_tool_delivery"||!invocationId||r.delivery.invocationId!==invocationId||canonical(r.delivery.initial)!==canonical(request))return {status:"denied"};
        memoryOwner(request.disclosure.identity.owner,binding.context.scope);
        const allowed = r.delivery.part==="source"||canonical(binding.context.scope)===canonical(scope);
        if (allowed && retain) deliveries.set(canonical([binding.context.scope,r]), {scope:binding.context.scope,request:r});
        return {status:allowed?"allowed":"denied"};},
      attachExposure:()=>({status:"denied"}),resolveStorage:()=>({status:"denied"}),subscribeInvalidation:(s,f)=>input.subscribe(f)};
    const made=createPolicyBoundary(scope,host);if(made.status!=="allowed")return refuse();policy=made.value;
    const guarded:PolicyBoundary={...made.value,guard:(r,effect)=>input.supervise(()=>made.value.guard(r,async access=>{await renew();const v=await effect(access);await renew();return v;})),dispose(){}};
    await renew();
    const payload:InstalledMaintenancePayload=Object.freeze({candidate:prepared.candidate,recorder:prepared.candidate.recorder,scope,request,policy:guarded,host,prepared,index,
      consumer,signal:input.signal,configuration:JSON.stringify(config),live,claim(id){if(invocationId)return refuse();invocationId=id;},supervise:input.supervise,
      quiesce:()=>index!.dispose(),dispose(){prepared.dispose();policy!.dispose();}});
    return Object.freeze({kind:"prepared" as const,prepared:new PreparedInstalledMaintenance(maintenanceIssuer,payload),
      publication: { original, scope, request, host, deliveries,
        async renew(){live();await input.current();await original.renew();if(canonical(await route())!==canonical(selected))return refuse();live();},
        async dispose(){original.dispose();await index!.dispose();policy!.dispose();} }});
  }catch(error){original.dispose();await index?.dispose();policy?.dispose();throw error;}
}

export type InstalledMaintenancePublicationResult =
  | Readonly<{ status: "saved" | "no_progress"; batch: OwnerMaintenanceBatch }>
  | Readonly<{ status: "skipped"; reason: "below_pressure" | "unchanged_trigger" }>
  | Readonly<{ status: "refused" | "failed" | "unconfirmed" }>;

/** Private finite owner. No result, candidate, identity or grant is supplied by
 * the caller. The original complete capture survives the fixed worker's F1. */
export async function runSessionInstalledMaintenancePublication(
  input: InstalledMaintenancePreparationInput & { loadComparison(): Promise<Pick<NativeBinding, "compareOwnerMaintenance">> },
  worker: Pick<ReturnType<typeof createNativeStageWorkers>, "runInstalledMaintenance">,
): Promise<InstalledMaintenancePublicationResult> {
  const refuse = (): never => { throw Error("OM_INSTALLED_MAINTENANCE_PUBLICATION_REFUSED"); };
  let held: Extract<Awaited<ReturnType<typeof prepareInstalledMaintenance>>, { kind: "prepared" }> | undefined;
  let attempt: OwnerMaintenanceAttempt | undefined;
  let final: Awaited<ReturnType<typeof finalizeOwnerMaintenanceProposal>> | undefined;
  let uncertain: "begin" | "publish" | "fail" | undefined;
  const write = createSessionHistoryPolicy(input);
  const scoped = { databasePath: input.identity.databasePath, scope: input.scope };
  function checker(op: OwnerMaintenanceOperation, args: Record<string, unknown>) {
    // Capture before issue, including the identical immutable proposal/digest.
    const captured = captureRuntimeRequest(op, args);
    return (raw: unknown) => {
      const r = raw as { status?: string };
      return validateRuntimeReply(JSON.stringify(r?.status === "ok" ? { ...r, operation: op } : r), captured);
    };
  }
  // Only definite precommit refusals clear uncertainty. Transport, storage,
  // malformed replies and unclassified codes never prove absence of a write.
  function known(code: string) {
    return ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "UNSUPPORTED_SCHEMA", "UNRELATED_DATABASE", "SCOPE_NOT_FOUND", "RETIRED_SCOPE",
      "STALE_PROGRESS", "BATCH_CONFLICT", "UNEXAMINED_OBSERVATION", "UNCHANGED_MAINTENANCE_TRIGGER", "MAINTENANCE_CONFLICT", "READ_BINDING_MISMATCH"].includes(code);
  }
  async function cumulative<T>(effect: () => Promise<T>): Promise<T> {
    const owner = held!.publication, fences: { invalid: boolean; boundary: PolicyBoundary }[] = [];
    const grants = [{ scope: owner.scope, request: owner.request }, ...owner.deliveries.values()];
    async function acquire(at: number): Promise<T> {
      if (at === grants.length) {
        await owner.renew(); input.live();
        if (fences.some(f => f.invalid)) return refuse();
        return effect(); // No await between the final fence check and issue.
      }
      const grant = grants[at], fence = { invalid: false, boundary: undefined as unknown as PolicyBoundary };
      const host: PolicyHost = { ...owner.host,
        subscribeInvalidation(scope, invalidate) { return owner.host.subscribeInvalidation(scope, () => { fence.invalid = true; invalidate(); }); } };
      const made = createPolicyBoundary(grant.scope, host); if (made.status !== "allowed") return refuse();
      fence.boundary = made.value; fences.push(fence);
      const result = await made.value.guard(grant.request, () => acquire(at + 1));
      input.live(); if (result.status !== "allowed" || fences.some(f => f.invalid)) return refuse();
      return result.value;
    }
    try { await owner.renew(); return await acquire(0); }
    finally { for (const f of fences) f.boundary.dispose(); }
  }
  async function exact<T>(domain: string, args: Record<string, unknown>, effect: () => Promise<T>, delivered = false): Promise<T> {
    await held!.publication.renew(); input.live();
    let invalidated = false;
    const authority = createSessionHistoryPolicy({ ...input, subscribe(invalidate) {
      return input.subscribe(() => { invalidated = true; invalidate(); });
    } });
    const issue = () => { input.live(); if (invalidated) return refuse(); return effect(); };
    return authority.metadata(domain, args, async () => {
      if (delivered) return cumulative(issue);
      await held!.publication.renew(); return issue();
    }, "commit");
  }
  function saved(batch: OwnerMaintenanceBatch): InstalledMaintenancePublicationResult {
    return Object.freeze({ status: batch.outcome === "completed" ? "saved" : "no_progress", batch });
  }
  try {
    const prepared = await prepareInstalledMaintenance(input, worker, true);
    if (prepared.kind !== "prepared") return { status: "skipped", reason: "below_pressure" };
    held = prepared;
    const original = held.publication.original, { request, pressure, candidate } = original;
    if (!pressure.underPressure) return refuse();
    const args = immutable({ ...scoped, snapshot: request.snapshot, kind: input.recordKind, attemptId: randomUUID(),
      identity: { pressure: request.pressureTokens, target: request.targetTokens, renderer: pressure.rendererVersion,
        estimator: pressure.estimatorVersion, policy: input.revision, operatorRetry: null } });
    const begun = checker("begin_owner_maintenance", args);
    let started: ReturnType<typeof begun>;
    try {
      started = await exact("om-installed-maintenance-begin-v1", args, async () => {
        uncertain = "begin";
        const r = begun(await input.store.beginOwnerMaintenance(args));
        if (r.status === "error") { if (known(r.code)) uncertain = undefined; else return refuse(); }
        return r;
      });
    } catch (error) {
      if (uncertain !== "begin") throw error;
      // A lost begin may be confirmed by this exact issued ID only. No new
      // attempt, trigger or candidate is allocated, and the begin is not retried.
      const confirmArgs = immutable({ ...scoped, owner: request.snapshot.owner, window: request.snapshot.window, kind: input.recordKind, attemptId: args.attemptId });
      const confirmation = checker("read_owner_maintenance_attempt", confirmArgs);
      started = await exact("om-installed-maintenance-confirm-attempt-v1", confirmArgs, async () => {
        const r = confirmation(await input.store.readOwnerMaintenanceAttempt(confirmArgs));
        if (r.status !== "ok" || !("result" in r) || !r.result || !("outcome" in r.result) || r.result.outcome !== "started") return refuse();
        return begun({ wireVersion: 3, status: "ok", scope: input.scope, result: r.result.attempt });
      });
    }
    if (started.status !== "ok" || !("result" in started)) {
      if (started.status === "error" && started.code === "UNCHANGED_MAINTENANCE_TRIGGER") return { status: "skipped", reason: "unchanged_trigger" };
      return { status: uncertain ? "unconfirmed" : "refused" };
    }
    attempt = started.result as OwnerMaintenanceAttempt; uncertain = undefined;
    const result = await worker.runInstalledMaintenance(held.prepared);
    input.live();
    if (result.status !== "finished" || result.result.status !== "draft"
      || result.delivery.invocationId !== result.preparedInput.runId
      || result.delivery.candidateDigest !== held.publication.request.disclosure.candidateDigest
      || canonical(result.result.binding) !== canonical(candidate.recorderRequest.binding)) return refuse();
    await held.publication.renew();
    const publicationManifest = write.manifest("om-installed-maintenance-publication-v1", { attempt, result });
    const context: PolicyContext = { scope: held.publication.scope, policyRevision: input.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID };
    const admissionHost: PolicyHost = { apiVersion: 3,
      resolvePolicyContext() { input.live(); return context; },
      authorizeAccess(binding) { input.live(); return { status: canonical(binding.context) === canonical(context)
        && binding.request.action === "classification_admission" && canonical(binding.request.manifest) === canonical(publicationManifest)
        && canonical(binding.request.proposed) === canonical({ kind: "not_configured" }) ? "allowed" : "denied" }; },
      attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
      subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); } };
    const made = createPolicyBoundary(context.scope, admissionHost);
    if (made.status !== "allowed") return refuse();
    const admissions = [];
    try {
      for (const a of result.result.additions) {
        const admitted = await cumulative(() => made.value.admitClassification({ manifest: publicationManifest, proposed: a.proposedClassification }));
        if (admitted.status !== "allowed") return refuse();
        admissions.push({ localKey: a.localKey, admission: admitted.value });
      }
    } finally { made.value.dispose(); }
    // Constructor references were delivered in the checked initial prompt.
    // Dynamic support comes only from this worker's actual full deliveries.
    const initial: OwnerFullReadInput[] = candidate.recorderRequest.references.map(ref => {
      const record = request.snapshot.active.find(p => p.header.id === ref.id), body = request.bodies.find(b => b.header.id === ref.id);
      if (!record || !body) return refuse();
      return { membership: { record, state: "active", event: null }, body };
    });
    const reads = new Map(initial.map(r => [r.body.header.id, r]));
    for (const r of result.fullReads) reads.set(r.body.header.id, r);
    const captured = { binding: candidate.recorderRequest.binding, references: candidate.recorderRequest.references, active: request.snapshot.active.map(p => ownerReadReference(p)) };
    const added = captureOwnerFullReads(result.fullReads, captured);
    const recorded = { ...captured, references: registeredOwnerInventory(captured, added.references) };
    const binding = await input.loadComparison(); await held.publication.renew();
    final = await finalizeOwnerMaintenanceProposal({ request, candidate, draft: result.result, recorded, fullReads: [...reads.values()], attempt,
      batchId: randomUUID(), additionIds: result.result.additions.map(a => ({ localKey: a.localKey, id: randomUUID() })), admissions,
      policyRevision: input.revision }, binding);
    const comparison = final.comparison;
    if (canonical(comparison.identity) !== canonical(pressure.identity) || comparison.before.emittedBytes !== pressure.emittedBytes
      || comparison.before.estimatedTokens !== pressure.estimatedTokens || comparison.rendererVersion !== pressure.rendererVersion
      || comparison.estimatorVersion !== pressure.estimatorVersion || comparison.targetTokens !== request.targetTokens) return refuse();
    const publishArgs = immutable({ ...scoped, proposal: final.proposal, expectedComparedDigest: final.expectedComparedDigest });
    const publication = checker("publish_owner_maintenance", publishArgs);
    const published = await exact("om-installed-maintenance-publish-v1", publishArgs, async () => {
      uncertain = "publish";
      const r = publication(await input.store.publishOwnerMaintenance(publishArgs));
      if (r.status === "error") { if (known(r.code)) uncertain = undefined; return refuse(); }
      if (!("result" in r)) return refuse();
      return r.result as OwnerMaintenanceBatch;
    }, true);
    uncertain = undefined; return saved(published);
  } catch {
    if (uncertain === "publish" && held && final) {
      // Exactly one authorized identity/digest read. Never retry a write.
      try {
        const { snapshot, batchId } = final.proposal;
        const args = immutable({ ...scoped, owner: snapshot.owner, window: snapshot.window, batchId, expectedDigest: final.expectedComparedDigest });
        const readback = checker("read_owner_maintenance_batch", args);
        const publication = checker("publish_owner_maintenance", { ...scoped, proposal: final.proposal, expectedComparedDigest: final.expectedComparedDigest });
        const batch = await exact("om-installed-maintenance-confirm-v1", args, async () => {
          const r = readback(await input.store.readOwnerMaintenanceBatch(args));
          if (r.status !== "ok" || !("result" in r) || !r.result) return refuse();
          const value = r.result as OwnerMaintenanceBatch;
          // Readback must satisfy the original publication reply, not only ID.
          const confirmed = publication({ wireVersion: 3, status: "ok", scope: input.scope, result: value });
          if (confirmed.status !== "ok") return refuse(); return value;
        }, true);
        return saved(batch);
      } catch { return { status: "unconfirmed" }; }
    }
    if (uncertain) return { status: "unconfirmed" };
    if (held && attempt) {
      try {
        const args = immutable({ ...scoped, attempt });
        const failed = checker("fail_owner_maintenance", args);
        await exact("om-installed-maintenance-fail-v1", args, async () => {
          uncertain = "fail";
          const r = failed(await input.store.failOwnerMaintenance(args));
          if (r.status === "error") { if (known(r.code)) uncertain = undefined; return refuse(); }
        }, true);
        uncertain = undefined; return { status: "failed" };
      } catch { return { status: uncertain ? "unconfirmed" : "refused" }; }
    }
    return { status: "refused" };
  } finally { if (held) { await held.prepared.dispose(); await held.publication.dispose(); } }
}

/** Thin native invocation owner. It neither admits source work nor persists drafts. */
export function createNativeStageWorkers(input: {
  readonly host: NativeStageHost; readonly config: OmConfig;
  readonly binding: Pick<NativeBinding, "prepareStageCandidate" | "createRecorder"> & Partial<Pick<NativeBinding, "prepareMaintenanceCandidate" | "createMaintenanceRecorder">>;
  readonly signal: AbortSignal; readonly environment?: HostEnvironment;
  readonly timeoutMs?: number;
}) {
  const { config, signal, environment } = input;
  const maintenanceConsumer=Symbol("fixed-maintenance-worker");
  const currentConfig = input.host.currentConfig, resolveWorkspace = input.host.resolveAgentWorkspaceDir;
  const runNative = input.host.runEmbeddedAgent, profileApi = input.host.profileApi as Facade;
  const prepareCandidate = input.binding.prepareStageCandidate.bind(input.binding), createRecorder = input.binding.createRecorder.bind(input.binding);
  const timeoutMs = input.timeoutMs ?? 60000;
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 300000) throw new Error("OM_INVALID_CONFIGURATION");
  let disposed = false;
  type Invocation = {
    readonly id: string; readonly key: string; readonly controller: AbortController;
    readonly mode: "extraction" | "maintenance";
    admission: boolean; reason?: WorkerCode; recorder?: RecorderInvocation | MaintenanceRecorderInvocation | OwnerReflectorRecorder | OwnerMaintenanceRecorder;
    ledger?: ReturnType<typeof createMaintenanceInputLedger>; maintenance?: ReturnType<typeof createMaintenanceTools>;
    installedTools?: Awaited<ReturnType<typeof createInstalledMaintenanceReadTool>>;
    observation?: PreparedObservation; route?: { provider: string; model: string };
    responses?: ReturnType<typeof createResponsesEvidence>;
    candidate?: Extract<Awaited<ReturnType<typeof prepareCandidate>>, { status: "candidate" }> | InstalledCandidate | OwnerReflectorCandidate | OwnerMaintenanceCandidate | Extract<MaintenanceCandidateResult, { status: "candidate" }>;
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
          try { captured = prepare(args); if(!owner.installedTools || !["read_memory","search_memory"].includes(descriptor.name)) owner.ledger?.claim(callId,descriptor.name,captured); }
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
              if(owner.installedTools&&descriptor.name==="read_memory")return await owner.installedTools.execute(callId,captured,toolSignal);
              if(owner.installedTools&&descriptor.name==="search_memory")return await owner.installedTools.executeSearch(callId,captured,toolSignal);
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
              if(owner.installedTools)return await owner.installedTools.feedback(callId,descriptor.name,result);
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
  async function perform(request: StageCandidateRequest | MaintenanceCandidateRequest | undefined, authority: PolicyBoundary | SessionScopeAccess, options: NativeStageOptions, mode: "extraction" | "maintenance", installed?: InstalledObserverPayload | InstalledReflectorPayload | InstalledMaintenancePayload): Promise<WorkerResult> {
    const id = randomUUID(), key = `agent:${config.worker?.agentId}:om-worker:${id}`, controller = new AbortController();
    let ownedPolicy: PolicyBoundary | undefined = installed?.policy;
    const ownerMaintenance=installed&&"prepared" in installed?installed:undefined;
    let capturedMaintenance: MaintenanceCandidateRequest | undefined;
    const inv: Invocation = { id, key, controller, mode, admission: false, issued: new Set(), rejection: 0, repaired: 0, toolCalls: 0,
      close(reason) {
        inv.admission = false;
        if (reason) { inv.reason ??= reason; if (!installed) inv.recorder?.abandon(); ownerMaintenance?.prepared.dispose(); controller.abort(); }
      } };
    invocations.set(id, inv);
    ownerMaintenance?.claim(id);
    const shutdown = () => inv.close(disposed ? "DISPOSED" : "CANCELLED"), cancel = () => inv.close("CANCELLED");
    signal.addEventListener("abort", shutdown, { once: true }); options.signal?.addEventListener("abort", cancel, { once: true });
    const revoke = () => inv.close("POLICY_REFUSED");
    installed?.signal.addEventListener("abort", revoke, { once: true });
    const deadline = setTimeout(() => inv.close("TIMEOUT"), timeoutMs);
    const execute = async (): Promise<WorkerResult> => {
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
      const ownerReflector = installed && "recorder" in installed && !ownerMaintenance ? installed as InstalledReflectorPayload : undefined;
      if (installed ? candidate !== installed.candidate || candidate.wireVersion !== (ownerReflector || ownerMaintenance ? 3 : 2) || (ownerMaintenance ? !("profile" in candidate.recorderRequest) || candidate.recorderRequest.profile!=="installed_owner_maintenance_v1" : !("ownerOrientationBinding" in candidate))
        : candidate.wireVersion !== 1 || "ownerOrientationBinding" in candidate) return failure("CANDIDATE_REFUSED");
      if (installed && (config.worker?.agentId !== installed.request.disclosure.worker.agentId || JSON.stringify(config) !== installed.configuration)) return failure("INVALID_CONFIGURATION");
      inv.candidate = candidate;
      const boundScope = policyScope(scope(ownerMaintenance ? ownerMaintenance.scope : ownerReflector ? ownerReflector.scope : (candidate as Exclude<typeof candidate, OwnerReflectorCandidate | OwnerMaintenanceCandidate>).recorderRequest.scope, false));
      const stageConfig = config[candidate.stage === "installed_reflector" ? "reflector" : candidate.stage === "observation_maintenance" ? "observationMaintenance" : candidate.stage === "reflection_maintenance" ? "reflectionMaintenance" : candidate.stage];
      if (!config.enabled || !config.worker || !config.worker.sourceAgentIds.includes(boundScope.agentId)
        || stageConfig.instructions !== "" || (stageConfig.model !== null && !route)) return failure("INVALID_CONFIGURATION");
      const manifest: InputManifest = installed ? installed.request.manifest : Object.freeze((candidate as Exclude<typeof candidate, OwnerReflectorCandidate | OwnerMaintenanceCandidate>).inputInventory.map(({ role, ...rest }) => Object.freeze({ kind: role, ...rest })));
      const scoped = mode === "maintenance" && !ownerMaintenance ? authority as SessionScopeAccess : undefined;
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
        const created = ownerMaintenance ? {status:"created" as const,recorder:ownerMaintenance.recorder} : ownerReflector ? { status: "created" as const, recorder: ownerReflector.recorder } : mode === "maintenance"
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
        if(ownerMaintenance){
          inv.ledger=createMaintenanceInputLedger({candidate:ownerMaintenance.candidate,maxTurns:config.work.maxModelTurns});
          const search=await createInstalledMaintenanceSearch({maintenance:ownerMaintenance.prepared,index:ownerMaintenance.index,config,signal:controller.signal,live:ownerMaintenance.live});
          inv.installedTools=await createInstalledMaintenanceReadTool({prepared:ownerMaintenance.prepared,scope:{...ownerMaintenance.scope,nativeGeneration:ownerMaintenance.scope.nativeGeneration??null},worker:{agentId:selected.worker.agentId,...route},invocationId:id,ledger:inv.ledger,host:ownerMaintenance.host,
            current(){ownerMaintenance.live();if(inv.reason||controller.signal.aborted||disposed||signal.aborted||options.signal?.aborted||ownerMaintenance.signal.aborted)throw Error("om_worker_closed");},
            admit(){if(!inv.admission)throw Error("om_worker_closed");},search});
        }
        if (inv.maintenance || inv.installedTools) {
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
          if(inv.maintenance)await inv.maintenance.initial();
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
            ...(route ?? {}), ...(inv.ledger ? { thinkLevel: "off" as const, reasoningLevel: "off" as const, streamParams: { maxTokens: MAINTENANCE_INPUT_LIMITS.maxTokens } } : {}), modelFallbacksOverride: [], promptMode: "minimal", blindPrompt: true,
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
        if(inv.installedTools){try{await inv.installedTools.renew();}catch{return failure("POLICY_REFUSED");}}
        const result = await created.recorder.finish("clean");
        if(ownerMaintenance){
          if(result.status!=="draft"||!("binding" in result)||canonical(result.binding)!==canonical(ownerMaintenance.candidate.recorderRequest.binding)||result.stage!=="installed_maintenance")return failure("REJECTED_SUBMISSION");
          try{await inv.installedTools!.renew();}catch{return failure("POLICY_REFUSED");}
          const returned=await policy.guard(modelRequest,()=>Object.freeze({status:"finished" as const,result:result as Extract<OwnerMaintenanceFinishResult,{status:"draft"}>,preparedInput,responses,accounting:accounting!,
            inputAccounting:"invocation_delivered_input" as const,tokenFit:"retrospective_profile_acceptance" as const,fullReads:inv.installedTools!.fullReads(),delivery:inv.installedTools!.receipt()}));
          return returned.status==="allowed"&&!inv.reason?returned.value:failure(inv.reason??"POLICY_REFUSED");
        }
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
          if (inv.reason) return failure(inv.reason);
          const evidence = { inputAccounting: "host_reported_prepared_input" as const, tokenFit: "native_pre_prompt_estimate" as const, preparedInput, responses };
          return ownerReflector ? Object.freeze({ status: "finished" as const, result: result as OwnerReflectorFinishResult, ...evidence })
            : Object.freeze({ status: "finished" as const, result: result as FinishResult, ...evidence });
        });
        if (returned.status !== "allowed") { inv.close("POLICY_REFUSED"); return failure(inv.reason!); }
        return returned.value;
      });
      // guard rechecks current context after native settlement and recorder finish.
      if (guarded.status !== "allowed") { inv.close("POLICY_REFUSED"); return failure(inv.reason!); }
      return inv.reason ? failure(inv.reason) : guarded.value;
    } catch { inv.close("NATIVE_FAILURE"); return failure(inv.reason!); }
    };
    let tornDown = false;
    function teardown() {
      if (tornDown) return; tornDown = true;
      inv.installedTools?.dispose(); ownerMaintenance?.dispose();
      invocations.delete(id); ownedPolicy?.dispose(); clearTimeout(deadline);
      signal.removeEventListener("abort", shutdown); options.signal?.removeEventListener("abort", cancel);
      installed?.signal.removeEventListener("abort", revoke);
    }
    let handoff: Awaited<ReturnType<NonNullable<Invocation["installedTools"]>["prepareHandoff"]>> | undefined;
    try {
      const result = await execute();
      inv.close();
      if (!installed) inv.recorder?.abandon();
      await Promise.allSettled([...inv.issued]);
      if (installed) { inv.recorder?.abandon(); if ("recorder" in installed && inv.recorder !== installed.recorder) installed.recorder.abandon(); }
      // Settle all awaited teardown before acquiring the final cumulative grant.
      // Drafts and read/delivery evidence remain private until synchronous release.
      if (ownerMaintenance) await ownerMaintenance.quiesce();
      if (ownerMaintenance && result.status === "finished") {
        handoff = await inv.installedTools!.prepareHandoff();
        if (inv.reason) return failure(inv.reason);
        return handoff.release(result, teardown);
      }
      return inv.reason ? failure(inv.reason) : result;
    } catch { return failure(inv.reason ?? (ownerMaintenance ? "POLICY_REFUSED" : "NATIVE_FAILURE")); }
    finally { teardown(); handoff?.dispose(); }
  }
  const worker=Object.freeze({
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
    runInstalledReflector(prepared: PreparedInstalledReflector): Promise<NativeInstalledReflectorResult> {
      let installed: InstalledReflectorPayload;
      try { installed = consumeInstalledReflector(prepared); } catch { return Promise.resolve(failure("POLICY_REFUSED")); }
      let run: Promise<NativeInstalledReflectorResult>;
      try { run = installed.supervise(() => perform(undefined, installed.policy, {}, "extraction", installed) as Promise<NativeInstalledReflectorResult>); }
      catch { installed.recorder.abandon(); installed.policy.dispose(); return Promise.resolve(failure("POLICY_REFUSED")); }
      runs.add(run); void run.then(() => runs.delete(run), () => runs.delete(run)); return run;
    },
    runInstalledMaintenance(ticket:PreparedInstalledMaintenance):Promise<NativeInstalledMaintenanceResult>{
      let installed:InstalledMaintenancePayload;try{installed=consumeInstalledMaintenance(ticket,maintenanceConsumer);}catch{return Promise.resolve(failure("POLICY_REFUSED"));}
      let run:Promise<NativeInstalledMaintenanceResult>;
      try{run=installed.supervise(()=>perform(undefined,installed.policy,{},"maintenance",installed) as Promise<NativeInstalledMaintenanceResult>);}catch{run=installed.quiesce().then(()=>failure("POLICY_REFUSED")).finally(()=>installed.dispose());}
      runs.add(run);void run.then(()=>runs.delete(run),()=>runs.delete(run));return run;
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
  maintenanceConsumers.set(worker,maintenanceConsumer);return worker;
}
