import type { ServiceDriveContext } from "./service.ts";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

/** One finite, unregistered extraction callback. No maintenance, activation,
 * scheduler or retry owner. Stage methods retain their own policy and receipts. */
export function createInstalledExtractionDriver(): (context: ServiceDriveContext) => Promise<WorkOutcome> {
  return async context => {
    try {
      const refresh = () => {
        if (context.signal.aborted || context.binding.signal.aborted) throw Error("OM_INSTALLED_EXTRACTION_CANCELLED");
        return context.refresh();
      };
      // Retain the original wake even though later stage checks refresh it.
      const firstWake = refresh().wake, scope = context.dispatch.scope, binding = context.binding;
      if (!binding.verifyInstalledExtraction || !binding.publishInstalledObserver || !binding.publishInstalledReflector) return "failed";
      const verify = async () => {
        refresh();
        const route = await binding.verifyInstalledExtraction!(scope);
        refresh();
        return route;
      };
      const route = await verify();
      if (route === "history_first") {
        if (!binding.intakeHistory) return "failed";
        refresh();
        const intake = await binding.intakeHistory(scope);
        refresh();
        if (intake.status !== "sealed") return "failed";
      } else if (route !== "live_only") return "failed";
      // Resume interrupted handoff before a new source can see orientation.
      // Empty and partial-event barriers never issue a Reflector model call.
      if (await verify() !== route) return "failed";
      const prior = await binding.publishInstalledReflector(scope);
      refresh();
      switch (prior.status) {
        case "saved": case "clean_empty": return "yield";
        case "no_work":
          if (prior.reason !== "empty" && prior.reason !== "blocked") return "failed";
          break;
        case "refused": case "unconfirmed": return "failed";
        default: return "failed";
      }
      if (await verify() !== route) return "failed";
      const observed = await binding.publishInstalledObserver(scope);
      refresh();
      switch (observed.status) {
        case "saved": case "clean_empty": case "exclusions_only": {
          if (await verify() !== route) return "failed";
          const reflected = await binding.publishInstalledReflector(scope);
          refresh();
          switch (reflected.status) {
            case "saved": case "clean_empty": return "yield";
            case "no_work": return reflected.reason === "empty" || reflected.reason === "blocked" ? "yield" : "failed";
            // Publication uncertainty/refusal is not permission to rearm. The
            // already-confirmed Observer checkpoint remains independently saved.
            case "refused": case "unconfirmed": return "failed";
            default: return "failed";
          }
        }
        case "no_work":
          switch (observed.reason) {
            case "drained":
              if (prior.reason !== "empty") return "failed";
              return refresh().wake === firstWake ? "caught_up" : "yield";
            case "pending_history": case "pending_reflector": case "unsupported_pending_delivery":
            case "no_binding": case "end": case "cannot_fit":
              return "failed";
            default: return "failed";
          }
        case "refused": case "unconfirmed": return "failed";
        default: return "failed";
      }
    } catch {
      // Stage boundaries preserve pre-issue refusal versus unknown issuance.
      // Neither exceptions nor lost replies authorize a blind self-retry.
      return "failed";
    }
  };
}
