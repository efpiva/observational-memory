import { captureMaintenanceToolDelivery } from "./maintenance-tool-delivery-binding.ts";
import { captureMaintenanceDisclosure } from "./installed-maintenance-binding.ts";
import { captureReflectorDisclosure } from "./installed-reflector-binding.ts";
import { captureInstalledDisclosure } from "./installed-observer-binding.ts";
import type { Classification, InputManifest, Policy, PolicyFactory } from "@efpiva/observational-memory/policy/types";

function unrestricted(manifest: InputManifest, proposed?: Classification): boolean {
  return manifest.every((item) => item.classification.kind === "not_configured") &&
    (proposed === undefined || proposed.kind === "not_configured");
}
const decision = (allowed: boolean) => Object.freeze({ status: allowed ? "allowed" : "denied" });

/** No label semantics or fallback to public. Host approval remains mandatory. */
export const standalonePolicyFactory: PolicyFactory = Object.freeze({
  apiVersion: 3,
  create() {
    return Object.freeze<Policy>({
      apiVersion: 3 as const,
      installedObserverDisclosureVersion: 1 as const,
      installedReflectorDisclosureVersion: 1 as const,
      installedMaintenanceDisclosureVersion: 1 as const,
      installedMaintenanceToolDeliveryVersion: 1 as const,
      installedMaintenanceSearchDeliveryVersion: 1 as const,
      authorizeAccess({ context, request }) {
        if (request.action === "installed_maintenance_tool_delivery") {
          try {
            captureMaintenanceToolDelivery(request.delivery, request.manifest, context.scope);
            return decision(context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory");
          } catch { return decision(false); }
        }
        if (request.action === "installed_maintenance_disclosure") {
          try {
            captureMaintenanceDisclosure(request.disclosure, request.manifest, context.scope);
            return decision(context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory");
          } catch { return decision(false); }
        }
        if (request.action === "installed_reflector_disclosure") {
          try {
            captureReflectorDisclosure(request.disclosure, request.manifest, context.scope);
            return decision(context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory");
          } catch { return decision(false); }
        }
        if (request.action === "installed_observer_disclosure") {
          try {
            captureInstalledDisclosure(request.disclosure, request.manifest, context.scope);
            return decision(context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory");
          } catch { return decision(false); }
        }
        // A body grant for this exact owner header, never source/model authority.
        if (request.action === "owner_record_read") return decision(
          context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory"
          && request.manifest.length === 0 && request.ownerRecord.header.admittedClassification.kind === "not_configured"
          && Object.entries(request.ownerRecord.owner).every(([key, value]) => context.scope[key as keyof typeof context.scope] === value));
        // Separate container operation; exact correspondence remains host-owned.
        if (request.action === "native_history_container_read") return decision(
          context.classificationMode === "not_configured" && context.trustedCaller === "observational-memory"
          && request.manifest.length === 0 && /^[a-f0-9]{64}$/.test(request.container.bindingDigest));
        // New actions must opt in explicitly, never inherit an empty/source grant.
        if (!["source_access", "record_access", "search_rank", "model_request", "embedding_request", "commit", "classification_admission", "projection", "recall", "storage_resolution"].includes(request.action)) return decision(false);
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
