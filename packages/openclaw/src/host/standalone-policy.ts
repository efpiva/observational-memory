import { createHash } from "node:crypto";
import { createPolicyBoundary } from "../policy/boundary.ts";
import type { InputManifest, PolicyBoundary, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { BackfillCaptureOutcome, BackfillSetup, CaptureRequest, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Outcome } from "@efpiva/observational-memory/policy/types";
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
  /** Trusted exact effect, present only for the verified opt-in invocation. */
  backfill?: { readonly capture: CaptureRequest; readonly setup: BackfillSetup };
}): { boundary: PolicyBoundary; manifest: InputManifest;
  captureWithBackfill(store: RuntimeStore): Promise<Outcome<RuntimeResult<BackfillCaptureOutcome>>> } {
  const scope: PolicyScope = Object.freeze({ ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined });
  const context: PolicyContext = Object.freeze({ scope, policyRevision: input.policyRevision,
    classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
  const manifest: InputManifest = Object.freeze([Object.freeze({ kind: "source" as const, id: input.advancementId,
    scope, contentDigest: input.digest, classification: Object.freeze({ kind: "not_configured" as const }) })]);
  const expected = JSON.stringify(manifest);
  // These manifests never grant arbitrary record reads. Only the method below
  // selects metadata, and the commit binds the full capture, owner and setup.
  const scoped = Object.freeze({ databasePath: input.identity.databasePath, scope: input.scope });
  function effectManifest(domain: string, effect: unknown): InputManifest {
    const contentDigest = createHash("sha256").update(`${domain}\0`).update(JSON.stringify(effect)).digest("hex");
    return Object.freeze([...manifest, Object.freeze({ ...manifest[0], kind: "read" as const, id: domain, contentDigest })]);
  }
  let reading: string | undefined, committing: string | undefined;
  async function current() { input.assertLive(); await input.assertCurrent(); await assertStorageIdentity(input.identity); input.assertLive(); }
  const host: PolicyHost = {
    apiVersion: 3,
    async resolvePolicyContext() { await current(); return context; },
    async authorizeAccess(binding) {
      await current();
      const r = binding.request;
      const selected = JSON.stringify(r.manifest);
      const allowed = r.action === "storage_resolution" ? r.manifest.length === 0
        : !("proposed" in r) && (input.backfill
          ? (r.action === "record_access" && selected === reading) || (r.action === "commit" && selected === committing)
          : r.action === "commit" && selected === expected);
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
  const boundary = result.value;
  return { boundary, manifest, async captureWithBackfill(store) {
    if (!input.backfill) return refuse();
    const { capture, setup } = input.backfill;
    if (capture.databasePath !== scoped.databasePath || JSON.stringify(capture.scope) !== JSON.stringify(scoped.scope)
      || capture.target.advancementId !== input.advancementId || capture.target.deliveredMessagesDigest.value !== input.digest) return refuse();
    const readManifest = effectManifest("om-read-capture-owner-v1", scoped);
    reading = JSON.stringify(readManifest);
    try {
      const binding = await boundary.guard({ action: "record_access", manifest: readManifest }, async () => {
        await current();
        input.assertLive(); // Synchronous config/lifecycle fence in the issuing continuation.
        return store.readMemoryOwnerBinding(scoped);
      });
      if (binding.status !== "allowed") return binding;
      if (binding.value.status !== "ok") return { status: "allowed", value: binding.value };
      const request = Object.freeze({ ...capture, expected: binding.value.result, setup });
      const commitManifest = effectManifest("om-capture-with-backfill-v1", request);
      committing = JSON.stringify(commitManifest);
      return await boundary.guard({ action: "commit", manifest: commitManifest }, async () => {
        await current();
        input.assertLive(); // Do not borrow the helper's final check across an await.
        return store.captureTurnWithBackfill(request);
      });
    } finally { reading = undefined; committing = undefined; }
  } };
}
