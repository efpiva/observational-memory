import { types } from "node:util";
import { counter, plainData, scopeKeys, text } from "./admission-wire.ts";
import { scope } from "./runtime-store-wire.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";

/** Volatile metadata only. finish asserts local effect closure; it does not prove it. */
export interface WorkDispatch { readonly attempt: string; readonly wake: string; readonly scope: Readonly<RuntimeScope> }
export type WorkOutcome = "caught_up" | "yield" | "failed";
export const WORK_CODES = ["INVALID_REQUEST", "INVALID_LIMIT", "INVALID_SCOPE", "INCOMPATIBLE_WIRE", "CLOSED", "UNKNOWN_ATTEMPT", "COUNTER_EXHAUSTED", "TOO_LARGE", "NATIVE_FAILURE", "INVALID_REPLY", "UNTRUSTED_OWNER"] as const;
export type WorkCode = typeof WORK_CODES[number];
export interface WorkFailure { readonly wireVersion: 1; readonly status: "error"; readonly code: WorkCode }
interface Counts { readonly wireVersion: 1; readonly status: "ok"; readonly liveCount: number; readonly pendingCount: number }
export type WorkDispatchResult = (Counts & { readonly operation: "wake" | "finish"; readonly dispatches: readonly WorkDispatch[] }) | WorkFailure;
export type WorkRefreshResult = (Counts & { readonly operation: "refresh"; readonly dispatch: WorkDispatch }) | WorkFailure;
export type WorkAttemptsResult = (Counts & { readonly operation: "close" | "revoke"; readonly attempts: readonly string[] }) | WorkFailure;
export interface WorkCoordinator {
  wake(scope: RuntimeScope): WorkDispatchResult;
  refresh(attempt: string): WorkRefreshResult;
  finish(attempt: string, outcome: WorkOutcome): WorkDispatchResult;
  revoke(scope: RuntimeScope): WorkAttemptsResult;
  close(): WorkAttemptsResult;
}
export type CreateWorkCoordinatorResult = Readonly<{ wireVersion: 1; status: "ok"; coordinator: WorkCoordinator }> | WorkFailure;
const MAX_REQUEST = 32 * 1024;
const MAX_REPLY = 12 * 1024 * 1024;
const U64_MAX = "18446744073709551615";
const failure = (code: WorkCode): WorkFailure => Object.freeze({ wireVersion: 1, status: "error", code });
function invalid(): never { throw new Error("INVALID_DATA"); }
function attempt(value: unknown): string { return counter(value, U64_MAX, true); }
function count(value: unknown, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || value > max) invalid(); return value;
}
function fixedCode(error: unknown): WorkCode {
  if (typeof error === "object" && error !== null && !types.isProxy(error)) {
    const d = Object.getOwnPropertyDescriptor(error, "message");
    if (d && "value" in d && WORK_CODES.includes(d.value) && !["INVALID_REPLY", "UNTRUSTED_OWNER"].includes(d.value)) return d.value;
  }
  return "NATIVE_FAILURE";
}
/** Read a native class method without getters, coercion or custom property lookup. */
function commandCapability(owner: unknown): (wire: string) => unknown {
  if (typeof owner !== "object" || owner === null || types.isProxy(owner)) invalid();
  let descriptor = Object.getOwnPropertyDescriptor(owner, "command");
  if (!descriptor) {
    const proto: unknown = Object.getPrototypeOf(owner);
    if (typeof proto !== "object" || proto === null || types.isProxy(proto)) invalid();
    descriptor = Object.getOwnPropertyDescriptor(proto, "command");
  }
  if (!descriptor || !("value" in descriptor) || typeof descriptor.value !== "function" || types.isProxy(descriptor.value)) invalid();
  const method = descriptor.value;
  return wire => Reflect.apply(method, owner, [wire]);
}
function dispatch(value: unknown): WorkDispatch {
  const d = plainData(value, ["attempt", "wake", "scope"]);
  return Object.freeze({ attempt: attempt(d.attempt), wake: attempt(d.wake), scope: Object.freeze(scope(d.scope)) });
}
function sameScope(a: RuntimeScope, b: RuntimeScope): boolean { return scopeKeys.every(k => a[k] === b[k]); }
type Operation = "wake" | "refresh" | "finish" | "revoke" | "close";
type Request = { wireVersion: 1; operation: Operation; scope?: RuntimeScope; attempt?: string; outcome?: WorkOutcome };
type Reply = WorkDispatchResult | WorkRefreshResult | WorkAttemptsResult;
function reply(input: unknown, request: Request, max: number): Reply {
  const parsed: unknown = JSON.parse(text(input, MAX_REPLY));
  const field = request.operation === "refresh" ? "dispatch" : request.operation === "wake" || request.operation === "finish" ? "dispatches" : "attempts";
  const r = plainData(parsed, ["wireVersion", "status", "operation", "liveCount", "pendingCount", field]);
  if (r.wireVersion !== 1 || r.status !== "ok" || r.operation !== request.operation) invalid();
  const counts = { wireVersion: 1 as const, status: "ok" as const, liveCount: count(r.liveCount, max), pendingCount: count(r.pendingCount) };
  if (request.operation === "refresh") {
    const d = dispatch(r.dispatch);
    if (d.attempt !== request.attempt || counts.liveCount === 0 || counts.pendingCount === 0) invalid();
    return Object.freeze({ ...counts, operation: "refresh", dispatch: d });
  }
  if (request.operation === "wake" || request.operation === "finish") {
    // These greedy owner transitions admit at most one new task per call.
    if (!Array.isArray(r.dispatches) || r.dispatches.length > 1 || r.dispatches.length > counts.liveCount) invalid();
    const ds = r.dispatches.map(dispatch);
    if (ds.length && counts.pendingCount === 0) invalid();
    if (request.operation === "wake" && ds.some(d => !sameScope(d.scope, request.scope!) || d.attempt !== d.wake)) invalid();
    // An older pending generation may dispatch next, so attempt IDs are not
    // monotonically ordered across finishes. Only the exact released ID is stale.
    if (request.operation === "finish" && ds.some(d => d.attempt === request.attempt)) invalid();
    return Object.freeze({ ...counts, operation: request.operation, dispatches: Object.freeze(ds) });
  }
  if (!Array.isArray(r.attempts) || r.attempts.length > counts.liveCount) invalid();
  const attempts = r.attempts.map(attempt);
  if (new Set(attempts).size !== attempts.length || (request.operation === "revoke" && attempts.length > 1)) invalid();
  if (request.operation === "close" && (attempts.length !== counts.liveCount || counts.pendingCount !== 0)) invalid();
  return Object.freeze({ ...counts, operation: request.operation, attempts: Object.freeze(attempts) });
}
/** One synchronous native owner. Never starts tasks, retries, or recreates lost ownership. */
export function createWorkCoordinator(native: (wire: string) => unknown, maxWorkers = 4): CreateWorkCoordinatorResult {
  if (typeof maxWorkers !== "number" || !Number.isSafeInteger(maxWorkers) || maxWorkers < 1) return failure("INVALID_LIMIT");
  if (typeof native !== "function" || types.isProxy(native)) return failure("NATIVE_FAILURE");
  let command: (wire: string) => unknown;
  try { command = commandCapability(native(JSON.stringify({ wireVersion: 1, maxWorkers: String(maxWorkers) }))); }
  catch (error) { return failure(fixedCode(error)); }
  let untrusted = false;
  function invoke(operation: Operation, capture: () => Omit<Request, "wireVersion" | "operation">): Reply {
    if (untrusted && operation !== "close") return failure("UNTRUSTED_OWNER");
    let request: Request; let json: string;
    try {
      request = { wireVersion: 1, operation, ...capture() };
      json = text(JSON.stringify(request), MAX_REQUEST);
    } catch { return failure("INVALID_REQUEST"); }
    let value: unknown;
    try { value = command(json); }
    catch (error) {
      const code = fixedCode(error);
      if (code === "NATIVE_FAILURE" || code === "TOO_LARGE") untrusted = true;
      return failure(code);
    }
    try { return reply(value, request, maxWorkers); }
    catch { untrusted = true; return failure("INVALID_REPLY"); }
  }
  const coordinator: WorkCoordinator = Object.freeze({
    wake(input: RuntimeScope) { return invoke("wake", () => ({ scope: scope(input) })) as WorkDispatchResult; },
    refresh(input: string) { return invoke("refresh", () => ({ attempt: attempt(input) })) as WorkRefreshResult; },
    finish(input: string, outcome: WorkOutcome) {
      return invoke("finish", () => {
        if (outcome !== "caught_up" && outcome !== "yield" && outcome !== "failed") invalid();
        return { attempt: attempt(input), outcome };
      }) as WorkDispatchResult;
    },
    revoke(input: RuntimeScope) { return invoke("revoke", () => ({ scope: scope(input) })) as WorkAttemptsResult; },
    close() { return invoke("close", () => ({})) as WorkAttemptsResult; },
  });
  return Object.freeze({ wireVersion: 1, status: "ok", coordinator });
}
