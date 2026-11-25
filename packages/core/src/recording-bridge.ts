import { captureInstalledMaintenance, validateInstalledMaintenance } from "./owner-maintenance-candidate.ts";
import type { InstalledMaintenanceCandidateRequest, InstalledMaintenanceCandidateResult } from "./owner-maintenance-candidate.ts";
import { captureOwnerFullReads, registeredOwnerInventory, validateOwnerMaintenanceReply } from "./owner-maintenance-recording-wire.ts";
import type { CapturedOwnerMaintenanceRecorder, OwnerMaintenanceRecorder, OwnerMaintenanceFinishResult } from "./owner-maintenance-recording-wire.ts";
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
type RecorderMode =
  | { kind: "extraction"; captured: CapturedRecorder }
  | { kind: "maintenance"; captured: CapturedMaintenanceRecorder }
  | { kind: "ownerReflector"; captured: OwnerReflectorBinding }
  | { kind: "ownerMaintenance"; captured: CapturedOwnerMaintenanceRecorder };
function invocation(value: unknown, mode: RecorderMode): RecorderInvocation | MaintenanceRecorderInvocation | OwnerReflectorRecorder | OwnerMaintenanceRecorder {
  const maintenance = mode.kind === "maintenance" || mode.kind === "ownerMaintenance";
  let current: ReturnType<typeof holder> | undefined = holder(value, maintenance);
  let closed = false;
  function abandon() {
    closed = true;
    const owned = current; current = undefined;
    if (owned) dispose(owned.raw);
  }
  async function run(operation: "registerFullReads" | "preflight" | "submit" | "finish", input: unknown): Promise<PreflightResult | SubmitResult | FinishResult | MaintenanceSubmitResult | MaintenanceFinishResult | OwnerReflectorFinishResult | OwnerMaintenanceFinishResult> {
    if (closed) return recorderFailure("CLOSED");
    const owned = current;
    if (!owned) return recorderFailure("BUSY");
    current = undefined;
    let admittedTerminal: ReturnType<typeof terminal> | undefined;
    let argument: string;
    let registration: ReturnType<typeof captureFullReads> | undefined;
    let ownerRegistration: ReturnType<typeof captureOwnerFullReads> | undefined;
    try {
      if (operation === "registerFullReads") {
        if (mode.kind === "ownerMaintenance") { ownerRegistration = captureOwnerFullReads(input, mode.captured); argument = ownerRegistration.json; }
        else { registration = captureFullReads(input); argument = registration.json; }
      }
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
      const result = mode.kind === "ownerMaintenance" ? validateOwnerMaintenanceReply(e.reply, operation, mode.captured, admittedTerminal)
        : mode.kind === "ownerReflector" ? validateOwnerRecorderReply(e.reply, operation as "preflight" | "submit" | "finish", mode.captured, admittedTerminal)
        : mode.kind === "maintenance" ? validateMaintenanceReply(e.reply, operation, mode.captured, admittedTerminal)
        : validateRecorderReply(e.reply, operation as "preflight" | "submit" | "finish", mode.captured, admittedTerminal);
      if (registration && result.status === "ok" && mode.kind === "maintenance") mode.captured.references = registeredInventory(mode.captured, registration.references);
      if (ownerRegistration && result.status === "ok" && mode.kind === "ownerMaintenance") mode.captured.references = registeredOwnerInventory(mode.captured, ownerRegistration.references);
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
  return Object.freeze(mode.kind === "ownerMaintenance" ? { ...shared,
    registerFullReads: (reads: Parameters<OwnerMaintenanceRecorder["registerFullReads"]>[0]) => run("registerFullReads", reads) as Promise<PreflightResult>,
    submit: (json: string) => run("submit", json) as Promise<MaintenanceSubmitResult>,
    finish: (ending: Parameters<OwnerMaintenanceRecorder["finish"]>[0]) => run("finish", ending) as Promise<OwnerMaintenanceFinishResult>,
  } : mode.kind === "ownerReflector" ? { ...shared,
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
    const recorder=invocation(e.recorder,{kind:"ownerReflector",captured:captured.binding}) as OwnerReflectorRecorder;
    return Object.freeze({...candidate,recorder});
  } catch {disposeContinuation(envelope);return failure("INVALID_REPLY");}
}
export async function prepareInstalledMaintenanceCandidate(native: (json:string)=>unknown, input:InstalledMaintenanceCandidateRequest):Promise<InstalledMaintenanceCandidateResult> {
  const failure=(code:StageCode):InstalledMaintenanceCandidateResult=>Object.freeze({wireVersion:1,status:"error",code});
  let captured:ReturnType<typeof captureInstalledMaintenance>;
  try {captured=captureInstalledMaintenance(input);} catch {return failure("INVALID_REQUEST");}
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
    const validated=validateInstalledMaintenance(e.reply,captured);
    const recorder=invocation(e.recorder,{kind:"ownerMaintenance",captured:validated.captured}) as OwnerMaintenanceRecorder;
    return Object.freeze({...validated.candidate,recorder});
  } catch {disposeContinuation(envelope);return failure("INVALID_REPLY");}
}
/** Caller must abandon the resolved object if cancelled during unresolved creation. */
export async function createRecorder(create: (json: string) => unknown, request: RecorderRequest): Promise<CreateRecorderResult> {
  let captured: CapturedRecorder;
  try { captured = captureRecorder(request); } catch { return recorderFailure("INVALID_REQUEST"); }
  let value: unknown;
  try { value = await create(captured.json); } catch (error) { return recorderFailure(nativeCode(error)); }
  try { return { wireVersion: 1, status: "created", recorder: invocation(value, {kind:"extraction",captured}) as RecorderInvocation }; }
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
    return { wireVersion: 1, status: "created", recorder: invocation(value, {kind:"maintenance",captured}) as MaintenanceRecorderInvocation };
  } catch { dispose(value); return recorderFailure("INVALID_REPLY"); }
}
