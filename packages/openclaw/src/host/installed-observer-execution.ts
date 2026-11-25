import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { PolicyBoundary, PolicyContext, PolicyHost } from "@efpiva/observational-memory/policy/types";
import type { OmConfig } from "../config.ts";
import { canonical, inputFields } from "../worker-input.ts";
import { configuredResponsesRoute } from "../responses-evidence.ts";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { installedDisclosureRequest } from "../policy/installed-observer-binding.ts";
import type { InstalledCandidate } from "../policy/installed-observer-binding.ts";
import type { CaptureHost } from "./accepted-capture.ts";
import type { HostEnvironment } from "./profile.ts";
import { selectHostProfile } from "./profile.ts";
import { PLUGIN_ID } from "./capture-data.ts";
import { prepareSessionHistoricalObserverAuthority } from "./session-history-observer.ts";
import { prepareSessionOwnerOrientationAuthority } from "./session-owner-orientation.ts";

const refuse = (): never => { throw Error("OM_INSTALLED_OBSERVER_UNAVAILABLE"); };
/** Unexported constructor, invocation-local data, no capability registry. Only
 * trusted background preparation can issue this pair. No caller-supplied draft,
 * text, owner snapshot, descriptor or permission enters this constructor path. */
const issuer = Symbol("installed-observer-preparation");
class PreparedObserver {
  #claimed = false;
  readonly candidate: InstalledCandidate;
  readonly request: ReturnType<typeof installedDisclosureRequest>;
  readonly policy: PolicyBoundary;
  readonly signal: AbortSignal;
  readonly live: () => void;
  readonly configuration: string;
  readonly track: <T>(issued: Promise<T>) => Promise<T>;
  constructor(token: symbol, candidate: InstalledCandidate, request: ReturnType<typeof installedDisclosureRequest>,
    policy: PolicyBoundary, signal: AbortSignal, live: () => void, configuration: string, track: <T>(issued: Promise<T>) => Promise<T>) {
    if (token !== issuer) throw Error("OM_INSTALLED_OBSERVER_UNAVAILABLE");
    this.configuration = configuration; this.track = track;
    this.candidate = candidate; this.request = request; this.policy = policy; this.signal = signal; this.live = live;
    Object.freeze(this);
  }
  claim() { if (this.#claimed) return refuse(); this.live(); this.#claimed = true; return this; }
}
Object.freeze(PreparedObserver.prototype); Object.freeze(PreparedObserver);
export type PreparedInstalledObserver = PreparedObserver;
export function claimInstalledObserver(value: PreparedInstalledObserver) {
  if (!(value instanceof PreparedObserver)) return refuse();
  return value.claim();
}
/** First real issuer: sealed historical whole/fragment work. Execution has no
 * historical-origin branch. Non-model units never construct a permission. */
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
  // The supported default resolver is authoritative. Configured named overrides
  // need the native allowed-model resolver adapter, not a split/guess here.
  if (!config.enabled || !config.worker || config.observer.model !== null || config.observer.instructions !== "") return refuse();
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
    const api = input.host.profileApi as { runtime: { modelConfig: { resolveDefaultModelForAgent(p: unknown): unknown } } };
    const resolver = api.runtime.modelConfig;
    const raw = await resolver.resolveDefaultModelForAgent({ cfg, agentId: workerId }); input.live();
    const r = plainData(raw, ["provider", "model"]), result = Object.freeze({ provider: text(r.provider, 1024), model: text(r.model, 1024) });
    modelLive();
    if (!configuredResponsesRoute(cfg, result)) return refuse();
    return result;
  }
  const selectedRoute = await route(); input.live();
  const native = await input.loadCandidate(); input.live();
  const preparedCandidate = await native.prepareInstalledObserverCandidate({ stage: "installed_observer", expected: owner.expected,
    scope: unit.sources[0].scope, sources: unit.sources, ownerOrientation: owner.orientation,
    provenance: { kind: "historical_snapshot", acceptance: "acceptance_unknown" }, classificationMode: "not_configured", maxOutputBytes: 2 * 1024 * 1024 });
  input.live();
  if (preparedCandidate.status !== "candidate" || preparedCandidate.wireVersion !== 2) return refuse();
  function freeze<T>(value: T): T {
    if (value && typeof value === "object") { Object.values(value).forEach(freeze); Object.freeze(value); }
    return value;
  }
  const candidate = freeze(structuredClone(preparedCandidate));
  if (!source.sourceAuthorityDigest) return refuse();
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
  if (made.status !== "allowed") return refuse();
  async function renew() {
    input.live();
    await input.current(); input.live(); // One managed session/store refresh per combined guard.
    await source.renew(); input.live();
    await owner.renew(); input.live();
    if (canonical(await route()) !== canonical(selectedRoute)) return refuse();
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
  try { await renew(); input.live(); return Object.freeze({ kind: "prepared", prepared: new PreparedObserver(issuer, candidate, request, policy, input.signal, modelLive, JSON.stringify(config), issued => input.supervise(() => issued)) }); }
  catch (error) { policy.dispose(); throw error; }
}
