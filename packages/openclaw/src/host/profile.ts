import { types } from "node:util";

const TARGET = Object.freeze({ runtimeVersion: "2026.11.5", nodeVersion: "v24.22.2" });
type SelectedTarget = typeof TARGET & { readonly platform: string; readonly arch: string };
const HELD_PRODUCT_OPERATIONS = Object.freeze([
  "policy_admission", "accepted_payload_capture", "storage_identity", "source_generation_compatibility",
  "model_selection_and_auth", "native_worker_execution", "context_projection", "compaction",
  "memory_tools", "deletion_and_revocation", "packed_plugin_acceptance",
] as const);
const AGENT_ID = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export interface HostEnvironment {
  readonly nodeVersion: string;
  readonly platform: string;
  readonly arch: string;
}
export interface HostWorker {
  readonly agentId: string;
  readonly sourceAgentIds: readonly string[];
}
export type HostProfileResult =
  | {
    readonly status: "selected";
    readonly profile: "openclaw-2026.11.5";
    readonly target: SelectedTarget;
    readonly worker: HostWorker;
    readonly qualified: false;
    readonly heldProductOperations: typeof HELD_PRODUCT_OPERATIONS;
  }
  | { readonly status: "refused"; readonly code: "unsupported_target" | "missing_capability" | "invalid_worker_config" | "unsupported_tool_discovery" };

type Data = Record<string, unknown>;
// Injected host facades may be native proxies/lazy objects. Their bounded
// capability reads are trusted; configuration and worker data are not.
function hostObject(value: unknown): value is Data {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
function record(value: unknown): value is Data {
  return hostObject(value) && !types.isProxy(value);
}
// Config is a snapshot, not an accessor API. Never execute config/worker getters.
function data(value: unknown, key: string): unknown {
  if (!record(value) && !(Array.isArray(value) && !types.isProxy(value))) return undefined;
  const descriptor = Object.getOwnPropertyDescriptor(value, key);
  return descriptor && "value" in descriptor ? descriptor.value : undefined;
}
function identifier(value: unknown): value is string {
  return typeof value === "string" && AGENT_ID.test(value);
}
function workerSnapshot(config: unknown, worker: HostWorker): HostWorker | undefined {
  const agentId = data(worker, "agentId");
  const sources = data(worker, "sourceAgentIds");
  if (!identifier(agentId) || !Array.isArray(sources) || types.isProxy(sources)
    || sources.length < 1 || sources.length > 128) return undefined;
  const sourceAgentIds: string[] = [];
  for (let i = 0; i < sources.length; i++) {
    const id = data(sources, String(i));
    if (!identifier(id) || id === agentId || sourceAgentIds.includes(id)) return undefined;
    sourceAgentIds.push(id);
  }
  const entries = data(data(config, "agents"), "entries");
  if (!record(entries)) return undefined;
  const workerEntry = data(entries, agentId);
  if (!record(workerEntry) || data(workerEntry, "contextInjection") !== "never"
    || sourceAgentIds.some(id => !record(data(entries, id)))) return undefined;
  return Object.freeze({ agentId, sourceAgentIds: Object.freeze(sourceAgentIds) });
}

/** Shape selection only: no API/config retention, registration, policy grant or runtime qualification. */
export function selectHostProfile(
  api: unknown,
  worker: HostWorker,
  environment: HostEnvironment = { nodeVersion: process.version, platform: process.platform, arch: process.arch },
): HostProfileResult {
  const refuse = (code: Extract<HostProfileResult, { status: "refused" }>["code"]): HostProfileResult =>
    Object.freeze({ status: "refused", code });
  try {
    if (!hostObject(api)) return refuse("unsupported_target");
    const runtime = api.runtime;
    if (!hostObject(runtime) || runtime.version !== TARGET.runtimeVersion
      || environment.nodeVersion !== TARGET.nodeVersion
      || !((environment.platform === "darwin" && environment.arch === "arm64")
        || (environment.platform === "linux" && (environment.arch === "x64" || environment.arch === "arm64")))) return refuse("unsupported_target");
    const lifecycle = api.lifecycle;
    const agent = runtime.agent;
    const methods = [
      [api, ["registerContextEngine", "registerService", "registerTool", "on"]],
      [lifecycle, ["onDispose", "registerRuntimeLifecycle"]],
      [runtime.config, ["current"]],
      [runtime.state, ["resolveStateDir"]],
      [agent, ["resolveAgentDir", "resolveAgentWorkspaceDir", "runEmbeddedAgent"]],
      [hostObject(agent) ? agent.session : undefined, ["getSessionEntryAsync", "resolveStorePath"]],
      [runtime.modelConfig, ["resolveDefaultModelForAgent", "resolveAllowedModelRef"]],
      [runtime.modelAuth, ["resolveApiKeyForProvider"]],
    ] as const;
    if (methods.some(([owner, names]) => !hostObject(owner) || names.some(name => typeof owner[name] !== "function"))
      || !hostObject(lifecycle) || !(lifecycle.signal instanceof AbortSignal)) return refuse("missing_capability");
    // The API facade may be proxied, but config must still be a data snapshot,
    // never an accessor evaluated by selection.
    const configProperty = Object.getOwnPropertyDescriptor(api, "config");
    const config = configProperty && "value" in configProperty ? configProperty.value : undefined;
    const selectedWorker = workerSnapshot(config, worker);
    if (!selectedWorker) return refuse("invalid_worker_config");
    const toolSearch = data(data(config, "tools"), "toolSearch");
    if (toolSearch !== false && !(record(toolSearch) && data(toolSearch, "enabled") === false)) {
      return refuse("unsupported_tool_discovery");
    }
    return Object.freeze({
      status: "selected", profile: "openclaw-2026.11.5", target: Object.freeze({ ...TARGET, platform: environment.platform, arch: environment.arch }), worker: selectedWorker,
      qualified: false, heldProductOperations: HELD_PRODUCT_OPERATIONS,
    });
  } catch {
    // Never echo host data or error text through a refusal.
    return refuse("missing_capability");
  }
}
