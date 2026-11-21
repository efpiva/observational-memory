import type { Classification, InputManifest, Policy, PolicyFactory } from "@efpiva/observational-memory/policy/types";

function unrestricted(manifest: InputManifest, proposed?: Classification): boolean {
  return manifest.every((item) => item.classification.kind === "not_configured") &&
    (proposed === undefined || proposed.kind === "not_configured");
}
const decision = (allowed: boolean) => Object.freeze({ status: allowed ? "allowed" : "denied" });

/** No label semantics or fallback to public. Host approval remains mandatory. */
export const standalonePolicyFactory: PolicyFactory = Object.freeze({
  apiVersion: 2,
  create() {
    return Object.freeze<Policy>({
      apiVersion: 2 as const,
      authorizeAccess({ context, request }) {
        return decision(context.classificationMode === "not_configured" &&
          unrestricted(request.manifest, "proposed" in request ? request.proposed : undefined));
      },
      admitClassification(context, request) {
        return context.classificationMode === "not_configured" && unrestricted(request.manifest, request.proposed)
          ? { status: "allowed", value: { kind: "not_configured" } }
          : { status: "denied" };
      },
      authorizeExposure(binding) {
        return decision(binding.context.classificationMode === "not_configured" &&
          unrestricted(binding.manifest, binding.proposed) && binding.admitted.kind === "not_configured");
      },
      authorizeStorage(storage) {
        return decision(storage.context.classificationMode === "not_configured");
      },
    });
  },
});
