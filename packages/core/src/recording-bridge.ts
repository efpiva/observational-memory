import { types } from "node:util";
import { captureInstalledReflector, validateInstalledReflector } from "./owner-reflector-candidate.ts";
import type { InstalledReflectorCandidateRequest, InstalledReflectorCandidateResult } from "./owner-reflector-candidate.ts";
import { validateOwnerRecorderReply } from "./owner-reflector-wire.ts";
import type { OwnerReflectorBinding, OwnerReflectorFinishResult, OwnerReflectorRecorder } from "./owner-reflector-wire.ts";
import { STAGE_CODES } from "./stage-candidate.ts";
import type { StageCode } from "./stage-candidate.ts";
import { plainData } from "./admission-wire.ts";
import { boundedString, capturePreflight, captureRecorder, nativeCode, recorderFailure, terminal, validateRecorderReply } from "./recording-wire.ts";
import type { CapturedRecorder, CreateRecorderResult, FinishResult, PreflightResult, RecorderInvocation, RecorderRequest, SubmitResult } from "./recording-wire.ts";

import { captureFullReads, captureMaintenanceRecorder, registeredInventory, validateMaintenanceReply } from "./maintenance-recording-wire.ts";
import type { CapturedMaintenanceRecorder, CreateMaintenanceRecorderResult, MaintenanceFinishResult, MaintenanceRecorderInvocation, MaintenanceRecorderRequest, MaintenanceSubmitResult } from "./maintenance-recording-wire.ts";

type Method = (...args: unknown[]) => unknown;
function method(value: object, key: string): Method {
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && types.isProxy(proto)) throw new Error("INVALID_CAPABILITY");
  const d = Object.getOwnPropertyDescriptor(value, key) ?? (proto === null ? undefined : Object.getOwnPropertyDescriptor(proto, key));
  if (!d || !("value" in d) || typeof d.value !== "function") throw new Error("INVALID_CAPABILITY");
  return Function.prototype.bind.call(d.value, value) as Method;
}
function object(value: unknown): object {
  if (typeof value !== "object" || value === null || types.isProxy(value)) throw new Error("INVALID_CAPABILITY");
  return value;
}
function holder(value: unknown, maintenance = false) {
  const raw = object(value);
  return { raw, abandon: method(raw, "abandon"), preflight: method(raw, "preflight"), submit: method(raw, "submit"), finish: method(raw, "finish"), registerFullReads: maintenance ? method(raw, "registerFullReads") : undefined };
}
function dispose(value: unknown) {
  try { method(object(value), "abandon")(); } catch { /* Local disposition stays closed. No retry or exception text. */ }
}
function disposeContinuation(value: unknown) {
  // Even an invalid envelope may contain an owning holder. Never invoke getters.
  try {
    const d = Object.getOwnPropertyDescriptor(object(value), "recorder");
    if (d && "value" in d) dispose(d.value);
  } catch { /* No safely accessible owning continuation. */ }
}
function invocation(value: unknown, captured: CapturedRecorder | CapturedMaintenanceRecorder | OwnerReflectorBinding, maintenance = false, owner = false): RecorderInvocation | MaintenanceRecorderInvocation | OwnerReflectorRecorder {
  let current: ReturnType<typeof holder> | undefined = holder(value, maintenance);
  let closed = false;
  function abandon() {
    closed = true;
    const owned = current; current = undefined;
    if (owned) dispose(owned.raw);
  }
  async function run(operation: "registerFullReads" | "preflight" | "submit" | "finish", input: unknown): Promise<PreflightResult | SubmitResult | FinishResult | MaintenanceSubmitResult | MaintenanceFinishResult | OwnerReflectorFinishResult> {
    if (closed) return recorderFailure("CLOSED");
    const owned = current;
    if (!owned) return recorderFailure("BUSY");
    current = undefined;
    let admittedTerminal: ReturnType<typeof terminal> | undefined;
    let argument: string;
    let registration: ReturnType<typeof captureFullReads> | undefined;
    try {
      if (operation === "registerFullReads") { registration = captureFullReads(input); argument = registration.json; }
      else if (operation === "preflight") argument = capturePreflight(input);
      else if (operation === "submit") argument = boundedString(input); // Never parse/re-encode model JSON.
      else { admittedTerminal = terminal(input); argument = admittedTerminal; }
    } catch {
      if (operation === "preflight") current = owned; // Read-only transport refusal.
      else { closed = true; dispose(owned.raw); }
      return recorderFailure("INVALID_REQUEST");
    }
    let envelope: unknown;
    try { envelope = await owned[operation]!(argument); }
    catch (error) {
      disposeContinuation(error);
      if (closed) { dispose(owned.raw); return recorderFailure("CLOSED"); }
      const code = nativeCode(error);
      if (operation === "preflight" && ["INVALID_REQUEST", "TOO_LARGE"].includes(code)) current = owned;
      else { closed = true; dispose(owned.raw); }
      return recorderFailure(code);
    }
    if (closed) { disposeContinuation(envelope); return recorderFailure("CLOSED"); }
    try {
      const e = plainData(envelope, ["reply", "recorder"]);
      if (operation === "finish" ? e.recorder !== null : e.recorder === null || e.recorder === owned.raw) throw new Error("INVALID_CONTINUATION");
      const next = operation === "finish" ? undefined : holder(e.recorder, maintenance);
      const result = owner ? validateOwnerRecorderReply(e.reply, operation as "preflight" | "submit" | "finish", captured as OwnerReflectorBinding, admittedTerminal) : maintenance
        ? validateMaintenanceReply(e.reply, operation, captured as CapturedMaintenanceRecorder, admittedTerminal)
        : validateRecorderReply(e.reply, operation as "preflight" | "submit" | "finish", captured as CapturedRecorder, admittedTerminal);
      if (registration && result.status === "ok") {
        const c = captured as CapturedMaintenanceRecorder;
        c.references = registeredInventory(c, registration.references);
      }
      if (closed) { disposeContinuation(envelope); return recorderFailure("CLOSED"); }
      if (result.status === "error" && ["NATIVE_FAILURE", "CLOSED", "INVALID_REPLY"].includes(result.code)) {
        closed = true; disposeContinuation(envelope);
      } else {
        current = next;
        if (operation === "finish") closed = true;
      }
      return result;
    } catch {
      closed = true; disposeContinuation(envelope); dispose(owned.raw);
      return recorderFailure("INVALID_REPLY");
    }
  }
  const shared = {
    preflight: (ids: readonly string[]) => run("preflight", ids) as Promise<PreflightResult>,
    submit: (json: string) => run("submit", json) as Promise<SubmitResult>,
    finish: (ending: Parameters<RecorderInvocation["finish"]>[0]) => run("finish", ending) as Promise<FinishResult>,
    abandon,
  };
  return Object.freeze(owner ? { ...shared,
    finish: (ending: Parameters<OwnerReflectorRecorder["finish"]>[0]) => run("finish",ending) as Promise<OwnerReflectorFinishResult>,
  } : maintenance ? {
    ...shared,
    registerFullReads: (references: Parameters<MaintenanceRecorderInvocation["registerFullReads"]>[0]) => run("registerFullReads", references) as Promise<PreflightResult>,
    submit: (json: string) => run("submit", json) as Promise<MaintenanceSubmitResult>,
    finish: (ending: Parameters<MaintenanceRecorderInvocation["finish"]>[0]) => run("finish", ending) as Promise<MaintenanceFinishResult>,
  } : shared);
}
/** One native operation returns the exact candidate/holder pair. No public factory
 * accepts its echoed binding. Caller abandons the resolved recorder if cancelled. */
export async function prepareInstalledReflectorCandidate(native: (json:string)=>unknown, input:InstalledReflectorCandidateRequest):Promise<InstalledReflectorCandidateResult> {
  const failure=(code:StageCode):InstalledReflectorCandidateResult=>Object.freeze({wireVersion:1,status:"error",code});
  let captured:ReturnType<typeof captureInstalledReflector>;
  try {captured=captureInstalledReflector(input);} catch {return failure("INVALID_REQUEST");}
  let envelope:unknown;
  try {envelope=await native(captured.json);} catch(error) {
    // Even malformed native rejection envelopes can carry an accessible holder.
    disposeContinuation(error);
    if (typeof error === "object" && error !== null && !types.isProxy(error)) {
      const d=Object.getOwnPropertyDescriptor(error,"message");
      if(d && "value" in d && STAGE_CODES.includes(d.value) && d.value!=="INVALID_REPLY") return failure(d.value as StageCode);
    }
    return failure("NATIVE_FAILURE");
  }
  try {
    const e=plainData(envelope,["reply","recorder"]);
    const candidate=validateInstalledReflector(e.reply,captured);
    const recorder=invocation(e.recorder,captured.binding,false,true) as OwnerReflectorRecorder;
    return Object.freeze({...candidate,recorder});
  } catch {disposeContinuation(envelope);return failure("INVALID_REPLY");}
}
/** Caller must abandon the resolved object if cancelled during unresolved creation. */
export async function createRecorder(create: (json: string) => unknown, request: RecorderRequest): Promise<CreateRecorderResult> {
  let captured: CapturedRecorder;
  try { captured = captureRecorder(request); } catch { return recorderFailure("INVALID_REQUEST"); }
  let value: unknown;
  try { value = await create(captured.json); } catch (error) { return recorderFailure(nativeCode(error)); }
  try { return { wireVersion: 1, status: "created", recorder: invocation(value, captured) as RecorderInvocation }; }
  catch { dispose(value); return recorderFailure("INVALID_REPLY"); }
}
/** Uses the same captured native factory and consuming lifecycle as extraction. */
export async function createMaintenanceRecorder(create: (json: string) => unknown, request: MaintenanceRecorderRequest): Promise<CreateMaintenanceRecorderResult> {
  let captured: CapturedMaintenanceRecorder;
  try { captured = captureMaintenanceRecorder(request); } catch { return recorderFailure("INVALID_REQUEST"); }
  let value: unknown;
  try { value = await create(captured.json); } catch (error) { return recorderFailure(nativeCode(error)); }
  try {
    // Creation success must also correspond to the trusted inventory, not merely a holder.
    registeredInventory({ ...captured, references: [] }, captured.references);
    return { wireVersion: 1, status: "created", recorder: invocation(value, captured, true) as MaintenanceRecorderInvocation };
  } catch { dispose(value); return recorderFailure("INVALID_REPLY"); }
}
