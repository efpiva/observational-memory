import { RUNTIME_ERROR_CODES } from "@efpiva/observational-memory/runtime-store-wire";

// Closed, content-free vocabulary. Notes are invocation-local evidence, not authority.
const sites = ["ACTIVATION", "ATTACH", "CATALOG", "SELECTION", "SELECTED_READ", "SELECTED_CURRENT", "MANIFEST", "SAVED_BODY", "RENDER", "WINDOW", "CAPTURE_PAGE", "NATIVE_FULL", "NATIVE_PREFIX", "NATIVE_SUFFIX", "NATIVE_TAIL", "RECONCILE", "EMPTY_TAIL", "SAVED_SUFFIX", "MAPPING", "CONTINUATION", "SOURCE", "EXPOSURE"] as const;
export type ProjectionFailureSite = typeof sites[number];
export type ProjectionFailureReason = "UNAVAILABLE" | "MISMATCH" | "INVALID" | "PROJECTION_REBUILDING" | typeof RUNTIME_ERROR_CODES[number];
export type ProjectionFailureNote = (site: ProjectionFailureSite, reason?: ProjectionFailureReason) => void;
export function noteProjection(note: ProjectionFailureNote | undefined, site: ProjectionFailureSite, reason: ProjectionFailureReason = "UNAVAILABLE") {
  try { note?.(site, reason); } catch { /* Diagnostics never change effects or exceptions. */ }
}
export function projectionFailureCode(site: ProjectionFailureSite, reason: ProjectionFailureReason = "UNAVAILABLE"): string {
  const safeSite = sites.includes(site) ? site : "SOURCE";
  const safeReason = ["UNAVAILABLE", "MISMATCH", "INVALID", "PROJECTION_REBUILDING", ...RUNTIME_ERROR_CODES].includes(reason) ? reason : "UNAVAILABLE";
  return `OM_PROJECTION_REFUSAL_${safeSite}_${safeReason}`;
}
export function projectionReplyReason(raw: unknown): ProjectionFailureReason {
  try {
    if (raw && typeof raw === "object" && "status" in raw && raw.status === "error" && "code" in raw
      && RUNTIME_ERROR_CODES.includes(raw.code as typeof RUNTIME_ERROR_CODES[number])) return raw.code as typeof RUNTIME_ERROR_CODES[number];
  } catch { /* Never inspect exception text or let diagnostic reads affect a result. */ }
  return "UNAVAILABLE";
}
export async function projectionGuard<T>(note: ProjectionFailureNote | undefined, site: ProjectionFailureSite, operation: () => Promise<T>): Promise<T> {
  try { return await operation(); } catch (error) { noteProjection(note, site); throw error; }
}
