import { createInstalledExtractionDriver } from "./installed-extraction-driver.ts";
import { createMemoryDriver } from "./memory-driver.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

/** One finite, unregistered shared drive. The existing coordinator owns wakes
 * and exclusion; installed publishers retain pressure, guards and checkpoints. */
export function createInstalledMemoryDriver(): (context: ServiceDriveContext) => Promise<WorkOutcome> {
  const extraction = createInstalledExtractionDriver();
  return async context => {
    const { binding, dispatch: { scope } } = context;
    let route: "history_first" | "live_only" | undefined;
    const verify = async () => {
      if (context.signal.aborted || binding.signal.aborted) throw Error("OM_INSTALLED_MEMORY_CANCELLED");
      context.refresh();
      if (!binding.verifyInstalledExtraction || !binding.publishInstalledMaintenance) throw Error("OM_INSTALLED_MEMORY_UNSUPPORTED");
      const current = await binding.verifyInstalledExtraction(scope);
      if (context.signal.aborted || binding.signal.aborted) throw Error("OM_INSTALLED_MEMORY_CANCELLED");
      context.refresh();
      if ((current !== "history_first" && current !== "live_only") || (route !== undefined && current !== route)) throw Error("OM_INSTALLED_MEMORY_UNSUPPORTED");
      route = current;
    };
    return createMemoryDriver({
      async extraction() { await verify(); return extraction(context); },
      async maintenance({ kind }) {
        await verify();
        const result = await binding.publishInstalledMaintenance!(scope, kind);
        switch (result.status) {
          case "saved": case "no_progress": case "skipped": case "refused": case "unconfirmed": return { status: result.status };
          // A confirmed failed attempt is not an unknown effect. As with a
          // known refusal, the independent kind may still make progress.
          case "failed": return { status: "refused" };
          default: return { status: "unconfirmed" };
        }
      },
      diagnostic() { /* Publishers retain their own content-free diagnostics. */ },
    })(context);
  };
}
