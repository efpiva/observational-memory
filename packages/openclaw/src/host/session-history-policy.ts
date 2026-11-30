import { createHash } from "node:crypto";
import type { GuardRequest, InputManifest, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { BackfillBoundary, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { PLUGIN_ID } from "./capture-data.ts";

const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
export const historyHash = (domain: string, value: unknown): string => createHash("sha256").update(`${domain}\0`).update(JSON.stringify(value)).digest("hex");
export function assertInstalledHistorySetup(boundary: BackfillBoundary): void {
  if (boundary.setup.setupId !== "om-openclaw-initial-backfill-v1" || boundary.setup.profileId !== "openclaw-2026.11.5"
    || !/^[a-f0-9]{64}$/.test(boundary.setup.configId) || boundary.setup.sourceFormat !== "openclaw-2026.11.5/retained-events-v1"
    || boundary.target.owner.engineId !== PLUGIN_ID || boundary.target.owner.pluginId !== PLUGIN_ID) throw Error("OM_HISTORY_INTAKE_UNAVAILABLE");
}
/** Private invocation-local policy plumbing. Fresh host/durable proofs belong
 * around effects, never recursively inside policy-context callbacks. */
export function createSessionHistoryPolicy(input: {
  scope: Readonly<RuntimeScope>; revision: string; live(): void; subscribe(invalidate: () => void): () => void;
}) {
  const scope: PolicyScope = Object.freeze({ ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined });
  const context: PolicyContext = Object.freeze({ scope, policyRevision: input.revision,
    classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
  function manifest(domain: string, metadata: unknown): InputManifest {
    return Object.freeze([Object.freeze({ kind: "read" as const, id: domain, scope,
      contentDigest: historyHash(domain, metadata), classification: Object.freeze({ kind: "not_configured" as const }) })]);
  }
  async function guard<T>(request: GuardRequest, effect: () => Promise<T>): Promise<T> {
    input.live();
    const host: PolicyHost = {
      apiVersion: 3,
      resolvePolicyContext() { input.live(); return context; },
      authorizeAccess(binding) {
        input.live();
        return { status: same(binding.context, context) && same(binding.request, request) ? "allowed" : "denied" };
      },
      attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
      subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
    };
    const made = createPolicyBoundary(scope, host);
    if (made.status !== "allowed") throw Error("OM_HISTORY_INTAKE_UNAVAILABLE");
    try {
      const result = await made.value.guard(request, async () => { input.live(); return effect(); });
      input.live();
      if (result.status !== "allowed") throw Error("OM_HISTORY_INTAKE_UNAVAILABLE");
      return result.value;
    } finally { made.value.dispose(); }
  }
  function metadata<T>(domain: string, args: unknown, effect: () => Promise<T>, action: "record_access" | "source_access" | "commit" = "record_access"): Promise<T> {
    return guard({ action, manifest: manifest(domain, args) }, effect);
  }
  return { scope, manifest, guard, metadata };
}
