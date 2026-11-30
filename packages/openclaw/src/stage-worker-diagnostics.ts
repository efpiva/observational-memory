import { createHash } from "node:crypto";
import { types } from "node:util";
import { scopeKeys } from "@efpiva/observational-memory/admission-wire";
import type { ServiceDriveContext } from "./service.ts";
import { WORKER_CODES } from "./workers.ts";
import type { WorkerCode } from "./workers.ts";

const BRANCHES = ["error_result", "non_draft", "stage_mismatch", "scope_mismatch", "incompatible_derivation"] as const;
const RESULT_STATUSES = ["error", "finished", "unrecognized"] as const;
const DRAFT_STATUSES = ["error", "draft", "no_submission", "rejected", "incomplete", "cannot_fit", "withheld", "unrecognized"] as const;
const CORRELATION_PREFIX = "om-stage-dispatch-v1-sha256:";
export interface StageWorkerRefusalDetail {
  readonly stage: "observer" | "reflector";
  readonly branch: typeof BRANCHES[number];
  readonly resultStatus: typeof RESULT_STATUSES[number];
  readonly workerCode?: WorkerCode | "unrecognized";
  readonly draftStatus?: typeof DRAFT_STATUSES[number];
  /** Within-operation dispatch correlation only, not a host run identity. */
  readonly dispatchCorrelation: string;
}
/** Read only named own data fields. Never evaluate getters, proxies or toJSON. */
function field(value: unknown, key: string): unknown {
  if (!value || typeof value !== "object" || types.isProxy(value)) throw Error("INVALID_DIAGNOSTIC");
  const descriptor = Object.getOwnPropertyDescriptor(value, key);
  if (!descriptor) return undefined;
  if (!("value" in descriptor)) throw Error("INVALID_DIAGNOSTIC");
  return descriptor.value;
}
function allowed<T extends string>(value: unknown, choices: readonly T[]): value is T {
  return typeof value === "string" && choices.includes(value as T);
}
function token(value: unknown): string | null {
  if (value === null) return null;
  if (typeof value !== "string" || value.length === 0 || value.length > 1024 || Buffer.byteLength(value) > 4096) throw Error("INVALID_DIAGNOSTIC");
  return value;
}
function correlation(context: ServiceDriveContext): string {
  const dispatch = field(context, "dispatch"), scope = field(dispatch, "scope");
  // Fixed number/order of bounded existing fields; no serialization of input objects.
  const values = scopeKeys.map(key => {
    const value = token(field(scope, key));
    if (value === null && key !== "nativeGeneration") throw Error("INVALID_DIAGNOSTIC");
    return value;
  });
  const attempt = token(field(dispatch, "attempt"));
  if (attempt === null) throw Error("INVALID_DIAGNOSTIC");
  return CORRELATION_PREFIX + createHash("sha256").update("om-stage-dispatch-v1\0").update(JSON.stringify([values, attempt])).digest("hex");
}
/** Diagnostic failure must not mask the original publication refusal. */
export function workerRefusalDetail(context: ServiceDriveContext, stage: "observer" | "reflector", branch: StageWorkerRefusalDetail["branch"], result: unknown): StageWorkerRefusalDetail | undefined {
  try {
    const status = field(result, "status");
    const resultStatus = allowed(status, RESULT_STATUSES) ? status : "unrecognized";
    const code = resultStatus === "error" ? field(result, "code") : undefined;
    const draft = resultStatus === "finished" ? field(field(result, "result"), "status") : undefined;
    return Object.freeze({ stage, branch, resultStatus, dispatchCorrelation: correlation(context),
      ...(resultStatus === "error" ? { workerCode: allowed(code, WORKER_CODES) ? code : "unrecognized" as const } : {}),
      ...(resultStatus === "finished" ? { draftStatus: allowed(draft, DRAFT_STATUSES) ? draft : "unrecognized" as const } : {}) });
  } catch { return undefined; }
}
/** Strict logging boundary, even when a createDrive override supplies the detail. */
export function serializeWorkerRefusalDetail(value: unknown): string | undefined {
  try {
    const stage = field(value, "stage"), branch = field(value, "branch"), resultStatus = field(value, "resultStatus");
    const dispatchCorrelation = field(value, "dispatchCorrelation");
    if (!allowed(stage, ["observer", "reflector"]) || !allowed(branch, BRANCHES) || !allowed(resultStatus, RESULT_STATUSES)
      || typeof dispatchCorrelation !== "string" || dispatchCorrelation.length !== CORRELATION_PREFIX.length + 64
      || !dispatchCorrelation.startsWith(CORRELATION_PREFIX) || !/^[a-f0-9]{64}$/.test(dispatchCorrelation.slice(CORRELATION_PREFIX.length))) return undefined;
    const code = field(value, "workerCode"), draft = field(value, "draftStatus");
    return JSON.stringify({ stage, branch, resultStatus, dispatchCorrelation,
      ...(code !== undefined ? { workerCode: allowed(code, WORKER_CODES) ? code : "unrecognized" } : {}),
      ...(draft !== undefined ? { draftStatus: allowed(draft, DRAFT_STATUSES) ? draft : "unrecognized" } : {}) });
  } catch { return undefined; }
}
