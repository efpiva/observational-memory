import { mkdtemp, mkdir, writeFile, rm, realpath } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { parseOmConfig } from "../config.ts";
import type { RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { createAcceptedCapture } from "./accepted-capture.ts";
import type { CaptureHost, PublicCaptureSdk } from "./accepted-capture.ts";
import type { CapturePolicySelection } from "./standalone-policy.ts";

export const target = { nodeVersion: "v24.22.2", platform: "darwin", arch: "arm64" };
export const addonPath = process.env.OM_TEST_ADDON ?? fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url));
export const actualStore = () => loadNativeBinding(addonPath).runtimeStore;
export function gate() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}
export async function captureFixture(backfill?: { enabled: boolean; lookbackDays?: number | null }) {
  const root = await realpath(await mkdtemp(join(tmpdir(), "om-accepted-capture-")));
  const stateRoot = join(root, "state"), nativeStore = join(root, "openclaw-agent.sqlite"), legacyStore = join(root, "sessions.json");
  await mkdir(stateRoot, { mode: 0o700 }); await writeFile(nativeStore, "synthetic host path identity, not a native transcript", { mode: 0o600 });
  const pluginConfig = { enabled: true, worker: { agentId: "om-worker", sourceAgentIds: ["main"] }, ...(backfill ? { backfill } : {}) };
  const cfg: any = { plugins: { entries: { "observational-memory": { enabled: true, config: pluginConfig } } },
    tools: { toolSearch: false }, agents: { entries: { main: {}, "om-worker": { contextInjection: "never" } } } };
  const parsed = parseOmConfig(pluginConfig); if (parsed.status !== "enabled") throw new Error("fixture config");
  const controller = new AbortController(); let sessionId = "old"; const lookups: unknown[] = [];
  const registrations: Record<string, any> = {};
  const api: any = { id: "observational-memory", config: cfg, pluginConfig,
    registerContextEngine(id: string, factory: unknown) { if (this !== api) throw new Error("receiver"); registrations.engine = { id, factory }; },
    registerService(service: unknown) { if (this !== api) throw new Error("receiver"); registrations.service = service; },
    registerGatewayMethod(name: string, handler: unknown, options: unknown) {
      if (this !== api) throw new Error("receiver");
      (registrations.gateway ??= {})[name] = { handler, options };
    },
    registerTool(factory: unknown, options: any) {
      if (this !== api) throw new Error("receiver");
      const registration = { factory, options };
      (registrations.toolRegistrations ??= []).push(registration);
      if (options.names.includes("om_recall")) registrations.recall = registration;
      else registrations.tools = registration; // Preserve the established worker alias.
    }, on(event: string, handler: unknown) { if (this !== api) throw new Error("receiver"); registrations[event] = handler; },
    lifecycle: { signal: controller.signal,
      onDispose(callback: unknown) { if (this !== api.lifecycle) throw new Error("receiver"); registrations.dispose = callback; return () => {}; },
      registerRuntimeLifecycle(value: unknown) { if (this !== api.lifecycle) throw new Error("receiver"); registrations.lifecycle = value; } },
    runtime: { version: "2026.11.5",
      config: { current() { if (this !== api.runtime.config) throw new Error("receiver"); return cfg; } },
      state: { resolveStateDir() { if (this !== api.runtime.state) throw new Error("receiver"); return stateRoot; } },
      agent: { resolveAgentDir() {}, resolveAgentWorkspaceDir() {}, runEmbeddedAgent() {}, session: {
        resolveStorePath(_store: unknown, params: any) { if (this !== api.runtime.agent.session || params.agentId !== "main") throw new Error("receiver or agent"); return legacyStore; },
        async getSessionEntryAsync(params: unknown) { if (this !== api.runtime.agent.session) throw new Error("receiver"); lookups.push(params); return { sessionId }; },
      } }, modelConfig: { resolveDefaultModelForAgent(params: any) { if (this !== api.runtime.modelConfig || params.cfg !== cfg || params.agentId !== "om-worker") throw new Error("receiver or worker"); return { provider: "synthetic", model: "synthetic" }; }, resolveAllowedModelRef() {} }, modelAuth: { resolveApiKeyForProvider() {} },
    } };
  const host: CaptureHost = { profileApi: api, currentConfig: api.runtime.config.current.bind(api.runtime.config),
    resolveStateDir: api.runtime.state.resolveStateDir.bind(api.runtime.state), resolveStorePath: api.runtime.agent.session.resolveStorePath.bind(api.runtime.agent.session),
    getSessionEntryAsync: api.runtime.agent.session.getSessionEntryAsync.bind(api.runtime.agent.session), signal: controller.signal };
  let inventory = [legacyStore, nativeStore, `${nativeStore}-wal`, `${nativeStore}-shm`];
  const sdk: PublicCaptureSdk = {
    parseAgentSessionKey(key) { const m = /^agent:([^:]+):(.+)$/.exec(key); return m ? { agentId: m[1], rest: m[2] } : null; },
    resolveSessionStoreBackupPaths(params) { if (params.agentId !== "main" || params.storePath !== legacyStore) throw new Error("wrong configured source"); return inventory; },
    async delegateCompactionToRuntime(params) { return params; },
  };
  function turn(advancementKey = "accepted", incarnation = "old") {
    const a = { agentId: "main", sessionId: incarnation, sessionKey: "agent:main:main", storePath: nativeStore,
      generation: "historical-generation", entryId: "user-entry", rawSeq: 0, effectiveParentId: null, activeMessagePosition: 0 };
    return { advancementKey, admission: { ...a, logicalTurnId: "logical", role: "user" }, terminal: { ...a, entryId: "terminal", rawSeq: 1, activeMessagePosition: 1, effectiveParentId: "user-entry" },
      messages: [{ role: "user", content: "accepted é", opaque: { retained: true } }, { role: "assistant", content: "answer" }], sessionId: incarnation, sessionKey: a.sessionKey };
  }
  return { root, stateRoot, nativeStore, legacyStore, cfg, api, host, sdk, registrations, lookups, turn, controller,
    config: parsed.config,
    setSession(value: string) { sessionId = value; }, setInventory(value: string[]) { inventory = value; },
    consumer(store: RuntimeStore = actualStore(), policy?: CapturePolicySelection) {
      return createAcceptedCapture({ host, config: parsed.config, environment: target, loadSdk: async () => sdk, loadStore: async () => store, policy });
    },
    async clean() { await rm(root, { force: true, recursive: true }); },
  };
}
