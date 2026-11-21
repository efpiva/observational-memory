import { captureTelemetryProfile } from "./telemetry-config.ts";
import type { TelemetryProfile, Signal } from "./telemetry-config.ts";
import type { ExportOutcome } from "./telemetry-http.ts";
import type { StoreDiagnostic } from "@efpiva/observational-memory/diagnostics";
export const OPERATIONS = ["observer", "reflector", "observation_maintenance", "reflection_maintenance"] as const;
export type Operation = typeof OPERATIONS[number];
export const OUTCOMES = ["saved", "clean_empty", "refused", "unconfirmed", "cancelled", "skipped", "no_progress"] as const;
export type OperationOutcome = typeof OUTCOMES[number];
export interface Completion { readonly outcome: OperationOutcome; readonly records?: number; readonly changes?: number }
export interface OperationObservation { end(completion: Completion): void }
export interface TelemetryObserver {
  begin(operation: Operation): OperationObservation;
  work(counts?: { readonly liveCount: number; readonly pendingCount: number }): void;
  store(event: StoreDiagnostic): void;
}
export interface TelemetryBackend extends TelemetryObserver { flush(): Promise<void>; shutdown(): Promise<boolean> }
export interface TelemetryStatus {
  readonly state: "disabled" | "unconfigured" | "unsupported" | "starting" | "ready" | "stopped" | "shutdown_incomplete";
  readonly reason?: "disabled" | "missing_endpoint" | "invalid_profile" | "unsupported_protocol" | "unsupported_certificate" | "startup_failed";
  readonly exports: Readonly<Record<Signal, Readonly<{ attempts: number; last?: ExportOutcome }>>>;
}
const noopOperation: OperationObservation = Object.freeze({ end() {} });
/** Diagnostic calls never alter storage/policy outcomes, even with a throwing injected observer. */
export function observeOperation(observer: TelemetryObserver | undefined, operation: Operation): OperationObservation {
  let observation: OperationObservation | undefined;
  try { observation = observer?.begin(operation); } catch { /* No effect authority. */ }
  return { end(value) { try { observation?.end(value); } catch { /* No effect authority. */ } } };
}
export function observeWork(observer: TelemetryObserver | undefined, counts?: { liveCount: number; pendingCount: number }): void {
  try { observer?.work(counts); } catch { /* No effect authority. */ }
}
/** Registration is inert. Environment capture precedes optional SDK loading at start. */
export function createTelemetry(enabled: boolean) {
  let state: TelemetryStatus["state"] = enabled ? "unconfigured" : "disabled";
  let reason: TelemetryStatus["reason"] = enabled ? "missing_endpoint" : "disabled";
  let backend: TelemetryBackend | undefined, starting: Promise<void> | undefined, stopping: Promise<void> | undefined, stopped = false;
  const exports: Record<Signal, { attempts: number; last?: ExportOutcome }> = { traces: { attempts: 0 }, metrics: { attempts: 0 }, logs: { attempts: 0 } };
  const observer: TelemetryObserver = {
    begin(operation) { try { return !stopped && backend ? backend.begin(operation) : noopOperation; } catch { return noopOperation; } },
    work(counts) { try { if (!stopped) backend?.work(counts); } catch { /* No effect authority. */ } },
    store(event) { try { if (!stopped) backend?.store(event); } catch { /* No effect authority. */ } },
  };
  return Object.freeze({ ...observer,
    start(environment?: NodeJS.ProcessEnv): Promise<void> {
      if (starting) return starting;
      if (stopped) return Promise.resolve();
      const profile: TelemetryProfile = captureTelemetryProfile(enabled, environment);
      if (profile.status !== "configured") { state = profile.status; reason = profile.reason; return starting = Promise.resolve(); }
      state = "starting"; reason = undefined;
      starting = import("./telemetry-sdk.ts").then(async sdk => {
        if (stopped) return;
        backend = sdk.createTelemetryBackend(profile, (signal, outcome) => {
          const count = exports[signal]; count.attempts = Math.min(Number.MAX_SAFE_INTEGER, count.attempts + 1); count.last = outcome;
        });
        state = "ready";
      }).catch(() => { if (!stopped) { state = "unsupported"; reason = "startup_failed"; } });
      return starting;
    },
    async flush(): Promise<void> { try { await starting; if (!stopped) await backend?.flush(); } catch { /* Fixed status is sufficient, never log exception. */ } },
    shutdown(): Promise<void> {
      if (stopping) return stopping;
      stopped = true;
      stopping = (async () => {
        await starting;
        try { state = !backend || await backend.shutdown() ? "stopped" : "shutdown_incomplete"; }
        catch { state = "shutdown_incomplete"; }
      })();
      return stopping;
    },
    status(): TelemetryStatus {
      return Object.freeze({ state, ...(reason ? { reason } : {}), exports: Object.freeze(Object.fromEntries(
        Object.entries(exports).map(([s, value]) => [s, Object.freeze({ ...value })]))) as TelemetryStatus["exports"] });
    },
  });
}
