import { createPolicyBoundary } from "../policy/boundary.ts";
import type { InputManifest, PolicyBoundary, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import { assertStorageIdentity } from "./storage-identity.ts";
import type { StorageIdentity } from "./storage-identity.ts";
import { PLUGIN_ID, refuse } from "./capture-data.ts";

/** Internal trusted selection, not a labeling API or additional plugin setting. */
export type CapturePolicySelection =
  | { readonly mode: "standalone"; readonly classificationMode: "not_configured"; readonly restrictions?: never }
  | { readonly mode: "required" | "custom"; readonly restrictions?: unknown };
export const standaloneCapturePolicy: CapturePolicySelection = Object.freeze({ mode: "standalone", classificationMode: "not_configured" });
export function approveStandalonePlacement(selection: CapturePolicySelection): void {
  // Custom factories need their own bootstrap authority. The extension seam is
  // deliberately not an implicit grant to create private storage.
  if (selection.mode !== "standalone" || selection.classificationMode !== "not_configured" || Object.hasOwn(selection, "restrictions")) refuse();
}
export function capturePolicyBoundary(input: {
  scope: RuntimeScope; identity: StorageIdentity; advancementId: string; digest: string;
  policyRevision: string; assertCurrent: () => Promise<void>; assertLive: () => void;
  subscribe: (invalidate: () => void) => () => void;
}): { boundary: PolicyBoundary; manifest: InputManifest } {
  const scope: PolicyScope = Object.freeze({ ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined });
  const context: PolicyContext = Object.freeze({ scope, policyRevision: input.policyRevision,
    classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
  const manifest: InputManifest = Object.freeze([Object.freeze({ kind: "source" as const, id: input.advancementId,
    scope, contentDigest: input.digest, classification: Object.freeze({ kind: "not_configured" as const }) })]);
  const expected = JSON.stringify(manifest);
  async function current() { input.assertLive(); await input.assertCurrent(); await assertStorageIdentity(input.identity); input.assertLive(); }
  const host: PolicyHost = {
    apiVersion: 2,
    async resolvePolicyContext() { await current(); return context; },
    async authorizeAccess(binding) {
      await current();
      const r = binding.request;
      const allowed = r.action === "storage_resolution" ? r.manifest.length === 0
        : r.action === "commit" && JSON.stringify(r.manifest) === expected && !("proposed" in r);
      return { status: allowed ? "allowed" : "denied" };
    },
    attachExposure() { return { status: "denied" }; },
    async resolveStorage() {
      await current();
      return { status: "allowed", value: { context, mode: "local_database", databasePath: input.identity.databasePath } };
    },
    subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
  };
  const result = createPolicyBoundary(scope, host);
  if (result.status !== "allowed") return refuse();
  return { boundary: result.value, manifest };
}
