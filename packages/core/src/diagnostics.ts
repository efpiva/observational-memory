import { plainData } from "./admission-wire.ts";
import type { RuntimeErrorCode } from "./runtime-store-wire.ts";

export type NativeCheckpointDiagnostic = Readonly<{
  version: 1; layer: "native"; operation: "read_checkpoint";
  site: "reader_acquisition" | "checkpoint_execution"; sqliteCode: number | null;
}>;
const captureSqlPhases = ["begin_immediate", "scope_check", "read_revision", "read_existing", "commit_duplicate",
  "insert_capture", "update_revision", "verify_revision", "commit_capture"] as const;
export type CaptureSqlPhase = typeof captureSqlPhases[number];
export type NativeCaptureDiagnostic = Readonly<{
  version: 1; layer: "native"; operation: "capture"; sqliteCode: number | null;
} & ({ site: "capture_store_acquisition" } | { site: "capture_execution"; phase?: CaptureSqlPhase })>;
const acquireSqlPhases = ["setup", "schema_begin", "schema_read", "schema_initialize", "schema_commit", "acquire_begin",
  "identity_insert", "identity_read", "retirement_check", "session_insert", "session_read", "scope_check", "scope_insert",
  "window_initialize", "acquire_commit"] as const;
export type AcquireSqlPhase = typeof acquireSqlPhases[number];
export type NativeAcquireDiagnostic = Readonly<{
  version: 1; layer: "native"; operation: "acquire"; site: "acquire_execution";
  sqliteCode: number | null; phase?: AcquireSqlPhase;
}>;
export type NativeStoreDiagnostic = NativeCheckpointDiagnostic | NativeCaptureDiagnostic | NativeAcquireDiagnostic;
export type StoreDiagnostic = NativeStoreDiagnostic | Readonly<{
  version: 1; layer: "typescript"; operation: "read_checkpoint" | "capture" | "acquire";
  site: "reply_refused"; code: RuntimeErrorCode;
}>;
export type DiagnosticSink = (event: StoreDiagnostic) => void;
export type RuntimeCommand = (request: string, diagnostic?: (event: unknown) => void) => unknown;

/** A closed, content-free observation, never storage or retry authority. */
export function nativeStoreDiagnostic(input: unknown): NativeStoreDiagnostic | undefined {
  try {
    if (typeof input !== "string" || input.length > 512 || !input.isWellFormed() || Buffer.byteLength(input) > 512) return;
    const event = plainData(JSON.parse(input), ["version", "layer", "operation", "site", "sqliteCode", "phase"], ["phase"]);
    if (event.version !== 1 || event.layer !== "native"
      || (event.sqliteCode !== null && (typeof event.sqliteCode !== "number" || !Number.isInteger(event.sqliteCode)
        || event.sqliteCode < -2147483648 || event.sqliteCode > 2147483647))) return;
    if (event.operation === "acquire" && event.site === "acquire_execution") {
      let phase: AcquireSqlPhase | undefined;
      if ("phase" in event) {
        phase = acquireSqlPhases.find(value => value === event.phase);
        if (phase === undefined) return;
      }
      return Object.freeze({ version: 1, layer: "native", operation: event.operation, site: event.site, sqliteCode: event.sqliteCode,
        ...(phase === undefined ? {} : { phase }) });
    }
    let phase: CaptureSqlPhase | undefined;
    if ("phase" in event) {
      if (event.operation !== "capture" || event.site !== "capture_execution") return;
      phase = captureSqlPhases.find(value => value === event.phase);
      if (phase === undefined) return;
    }
    if (event.operation === "read_checkpoint" && (event.site === "reader_acquisition" || event.site === "checkpoint_execution")) {
      return Object.freeze({ version: 1, layer: "native", operation: event.operation, site: event.site, sqliteCode: event.sqliteCode });
    }
    if (event.operation === "capture" && event.site === "capture_store_acquisition") {
      return Object.freeze({ version: 1, layer: "native", operation: event.operation, site: event.site, sqliteCode: event.sqliteCode });
    }
    if (event.operation === "capture" && event.site === "capture_execution") {
      return Object.freeze({ version: 1, layer: "native", operation: event.operation, site: event.site, sqliteCode: event.sqliteCode,
        ...(phase === undefined ? {} : { phase }) });
    }
  } catch { return; }
}
/** Compatibility parser: other operations remain unavailable to checkpoint-only callers. */
export function nativeCheckpointDiagnostic(input: unknown): NativeCheckpointDiagnostic | undefined {
  const event = nativeStoreDiagnostic(input);
  return event?.operation === "read_checkpoint" ? event : undefined;
}
export function emitStoreDiagnostic(sink: DiagnosticSink | undefined, event: StoreDiagnostic): void {
  try { sink?.(Object.freeze(event)); } catch { /* Diagnostic failure cannot change the operation. */ }
}
