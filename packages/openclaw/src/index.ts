import { omConfigSchema, parseOmConfig } from "./config.ts";
import { PLUGIN_ID, refuse } from "./host/capture-data.ts";
import { registerEnabledCapturePlugin } from "./registration.ts";
import type { RegistrationDependencies } from "./registration.ts";
export type { RegistrationDependencies } from "./registration.ts";

/** Explicit opt-in uses the same profile, policy and lifecycle admission as capture. */
export function registerCapturePlugin(apiValue: unknown, dependencies: RegistrationDependencies = {}): void {
  const api = apiValue as Record<string, any>;
  if (!api || api.id !== PLUGIN_ID) return refuse();
  const parsed = parseOmConfig(api.pluginConfig);
  if (parsed.status === "disabled") return;
  if (parsed.status !== "enabled" || !parsed.config.worker) return refuse();
  registerEnabledCapturePlugin(api, parsed.config, dependencies);
}
export default {
  id: PLUGIN_ID, name: "Observational Memory", description: "Session-local capture, background memory stages and invocation-bound exact recall. Projection remains in development.",
  configSchema: { jsonSchema: omConfigSchema },
  register(api: unknown): void { registerCapturePlugin(api); },
};
