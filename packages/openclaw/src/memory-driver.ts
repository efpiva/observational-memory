import type { createMaintenancePass, MaintenancePassResult } from "./maintenance-pass.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

export type MemoryDriverDiagnostic = "OM_MEMORY_DRIVER_CANCELLED" | "OM_MEMORY_DRIVER_FAILED";

/** One finite composition. Service owns effect closure; Rust owns wake/exclusion. */
export function createMemoryDriver(options: {
  readonly extraction: (context: ServiceDriveContext) => Promise<WorkOutcome>;
  readonly maintenance: (context: Parameters<ReturnType<typeof createMaintenancePass>>[0]) => Promise<Pick<MaintenancePassResult, "status">>;
  readonly diagnostic: (code: MemoryDriverDiagnostic) => void;
}): (context: ServiceDriveContext) => Promise<WorkOutcome> {
  const extraction = options.extraction.bind(options), maintenance = options.maintenance.bind(options);
  const diagnostic = options.diagnostic.bind(options);
  return async context => {
    try {
      const refresh = () => {
        if (context.signal.aborted) throw new Error("OM_MEMORY_DRIVER_CANCELLED");
        return context.refresh();
      };
      // Intermediate refreshes advance Rust's observed wake. None may replace
      // this frontier: newer accepted input may not have reached extraction.
      const startingWake = refresh().wake;
      const extracted = await extraction(context);
      if (extracted === "failed") return "failed";
      let refused = false;
      for (const kind of ["observation", "reflection"] as const) {
        if (context.signal.aborted) throw new Error("OM_MEMORY_DRIVER_CANCELLED");
        // Maintenance does not read new source input. Leave its wake unobserved
        // so an uncertain exit cannot park input that extraction never read.
        context.check();
        const result = await maintenance({ access: context.binding, scope: context.dispatch.scope, kind, signal: context.signal });
        if (result.status === "unconfirmed") return "failed";
        refused ||= result.status === "refused";
      }
      const latestWake = refresh().wake;
      // Maintenance output alone cannot rearm this invocation. Extraction
      // backlog and accepted arrivals retain their ordinary yield semantics.
      if (extracted === "yield" || latestWake !== startingWake) return "yield";
      return refused ? "failed" : "caught_up";
    } catch {
      try { diagnostic(context.signal.aborted ? "OM_MEMORY_DRIVER_CANCELLED" : "OM_MEMORY_DRIVER_FAILED"); } catch { /* No diagnostic authority. */ }
      return "failed";
    }
  };
}
