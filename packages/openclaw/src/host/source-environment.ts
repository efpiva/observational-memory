import { createHash } from "node:crypto";
import { text } from "@efpiva/observational-memory/admission-wire";
import { parseOmConfig } from "../config.ts";
import type { OmConfig } from "../config.ts";
import type { CaptureHost, PublicCaptureSdk } from "./accepted-capture.ts";
import { own, PLUGIN_ID, refuse } from "./capture-data.ts";
import { selectHostProfile } from "./profile.ts";
import type { HostEnvironment } from "./profile.ts";
import { approveStandalonePlacement, standaloneCapturePolicy } from "./standalone-policy.ts";
import type { CapturePolicySelection } from "./standalone-policy.ts";
import { existingPath } from "./storage-identity.ts";
import type { Placement } from "./storage-identity.ts";

/** Shared source identity/config checks only. No body reads or storage creation. */
export function createSourceEnvironment(options: {
  host: CaptureHost; config: OmConfig; environment?: HostEnvironment;
  policy?: CapturePolicySelection; assertLive(): void;
}) {
  const { host, config } = options;
  const fingerprint = JSON.stringify(config);
  const revision = createHash("sha256").update(fingerprint).digest("hex");
  const selection = options.policy ?? standaloneCapturePolicy;
  function configured() {
    options.assertLive(); approveStandalonePlacement(selection);
    // Never copy unrelated configuration or reinterpret credentials as labels.
    const cfg = host.currentConfig() as Record<string, unknown>;
    const plugins = own(cfg, "plugins"), entries = own(plugins, "entries"), plugin = own(entries, PLUGIN_ID);
    if (own(plugins, "enabled") === false || own(plugin, "enabled") === false) return refuse();
    const current = parseOmConfig(own(plugin, "config"));
    if (current.status !== "enabled" || JSON.stringify(current.config) !== fingerprint || !current.config.worker) return refuse();
    const profile = selectHostProfile({ ...host.profileApi, config: cfg }, current.config.worker, options.environment);
    if (profile.status !== "selected") return refuse();
    return cfg;
  }
  function canonical(sdk: PublicCaptureSdk, key: string, agentId?: string): string {
    const parsed = sdk.parseAgentSessionKey(key);
    if (!parsed || key !== `agent:${parsed.agentId}:${parsed.rest}` || (agentId !== undefined && parsed.agentId !== agentId)
      || !config.worker?.sourceAgentIds.includes(parsed.agentId) || parsed.agentId === config.worker.agentId) return refuse();
    return parsed.agentId;
  }
  function configuredStore(cfg: unknown, agentId: string): string {
    const session = own(cfg, "session"), store = session === undefined ? undefined : own(session, "store");
    if (store !== undefined && typeof store !== "string") return refuse();
    return text(host.resolveStorePath(store as string | undefined, { agentId }), 4096);
  }
  async function associated(sdk: PublicCaptureSdk, agentId: string, storePath: string, nativeStore: string): Promise<string> {
    const inventory = sdk.resolveSessionStoreBackupPaths({ agentId, storePath });
    if (!Array.isArray(inventory) || inventory.length < 1 || inventory.length > 32) return refuse();
    const native = await existingPath(nativeStore);
    const identities = new Set<string>();
    for (const artifact of inventory) {
      try { identities.add(await existingPath(artifact)); }
      catch (e) { if ((e as NodeJS.ErrnoException)?.code !== "ENOENT") throw e; }
    }
    if (!identities.has(native)) return refuse();
    return native;
  }
  async function placement(sdk: PublicCaptureSdk, agentId: string, nativeStore: string): Promise<Placement> {
    const cfg = configured();
    const storePath = configuredStore(cfg, agentId);
    const nativeStoreId = await associated(sdk, agentId, storePath, nativeStore);
    const stateRoot = await existingPath(host.resolveStateDir());
    configured();
    return Object.freeze({ stateRoot, agentId, nativeStoreId });
  }
  return Object.freeze({ configured, canonical, configuredStore, associated, placement, fingerprint, revision });
}
