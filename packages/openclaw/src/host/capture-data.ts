import { createHash } from "node:crypto";
import { types } from "node:util";
import { id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { AdmissionAnchor, AdmissionDescriptor } from "@efpiva/observational-memory/admission-wire";

export const PLUGIN_ID = "observational-memory";
export const refuse = (): never => { throw new Error("OM_CAPTURE_REFUSED"); };
export function own(value: unknown, key: string): unknown {
  if (!value || typeof value !== "object" || types.isProxy(value)) return refuse();
  const d = Object.getOwnPropertyDescriptor(value, key);
  if (!d) return undefined;
  if (!("value" in d)) return refuse();
  return d.value;
}
/** Finite JSON data only. No getters, proxies, custom serialization or omission. */
export function snapshotJson(value: unknown, maximum = 4 * 1024 * 1024): unknown {
  let bytes = 0, nodes = 0;
  const seen = new Set<object>();
  const charge = (s: string) => { bytes += Buffer.byteLength(s); if (bytes > maximum) refuse(); };
  function copy(v: unknown, depth: number): unknown {
    if (++nodes > 200_000 || depth > 128) return refuse();
    if (v === null || typeof v === "boolean" || typeof v === "number" || typeof v === "string") {
      if ((typeof v === "number" && !Number.isFinite(v)) || (typeof v === "string" && (v.length > maximum || !v.isWellFormed()))) return refuse();
      charge(JSON.stringify(v)); return v;
    }
    if (!v || typeof v !== "object" || types.isProxy(v) || seen.has(v)) return refuse();
    seen.add(v);
    const array = Array.isArray(v);
    if (!array && Object.getPrototypeOf(v) !== Object.prototype && Object.getPrototypeOf(v) !== null) return refuse();
    const keys = Reflect.ownKeys(v);
    if (keys.length > 200_001) return refuse();
    const result: unknown[] | Record<string, unknown> = array ? [] : Object.create(null);
    charge(array ? "[]" : "{}");
    if (array) {
      if (keys.length !== v.length + 1) return refuse();
      for (let i = 0; i < v.length; i++) {
        const d = Object.getOwnPropertyDescriptor(v, String(i));
        if (!d || !("value" in d) || !d.enumerable) return refuse();
        if (i) charge(","); (result as unknown[]).push(copy(d.value, depth + 1));
      }
    } else {
      for (const [i, key] of keys.entries()) {
        if (typeof key !== "string" || key.length > maximum || !key.isWellFormed()) return refuse();
        const d = Object.getOwnPropertyDescriptor(v, key);
        if (!d || !("value" in d) || !d.enumerable) return refuse();
        charge(`${i ? "," : ""}${JSON.stringify(key)}:`);
        (result as Record<string, unknown>)[key] = copy(d.value, depth + 1);
      }
    }
    seen.delete(v); return Object.freeze(result);
  }
  return copy(value, 0);
}
const anchorFields = ["agentId", "sessionId", "sessionKey", "storePath", "generation", "entryId", "rawSeq", "effectiveParentId", "activeMessagePosition", "idempotencyKey"];
export interface NativeAnchor {
  agentId: string; sessionId: string; sessionKey: string; storePath: string; generation: string;
  entryId: string; rawSeq: number; effectiveParentId: string | null; activeMessagePosition: number; idempotencyKey?: string;
}
function anchor(value: unknown, admission = false): NativeAnchor & { logicalTurnId?: string; role?: "user" } {
  const a = plainData(value, [...anchorFields, ...(admission ? ["logicalTurnId", "role"] : [])], ["idempotencyKey"]);
  for (const k of ["agentId", "sessionId", "sessionKey", "generation", "entryId"]) a[k] = id(a[k]);
  a.storePath = text(a.storePath, 4096);
  for (const k of ["rawSeq", "activeMessagePosition"]) if (typeof a[k] !== "number" || !Number.isSafeInteger(a[k]) || (a[k] as number) < 0) refuse();
  if (a.effectiveParentId !== null) a.effectiveParentId = id(a.effectiveParentId);
  if (Object.hasOwn(a, "idempotencyKey")) a.idempotencyKey = id(a.idempotencyKey);
  if (admission) { a.logicalTurnId = id(a.logicalTurnId); if (a.role !== "user") refuse(); }
  return Object.freeze(a) as unknown as ReturnType<typeof anchor>;
}
export interface OwnedTurn {
  advancementKey: string; admission: NativeAnchor & { logicalTurnId: string; role: "user" }; terminal: NativeAnchor;
  sessionId: string; sessionKey: string; messagesJson: string; digest: string; targets: readonly Record<string, unknown>[];
}
export function optionalTargets(params: unknown, mode: "strict" | "bootstrap" = "strict"): readonly Record<string, unknown>[] {
  const values = [own(params, "sessionTarget")];
  const context = own(params, "runtimeContext");
  if (context !== undefined) values.push(own(context, "sessionTarget"));
  const publicKeys = ["agentId", "sessionId", "sessionKey", "storePath", "threadId"];
  const keys = mode === "bootstrap" ? [...publicKeys, "expectedLifecycleRevision", "expectedWriterRunId"] : publicKeys;
  return values.filter(v => v !== undefined).map(v => {
    const target = plainData(v, keys, keys);
    // Bootstrap tolerates only these observed opaque host data fields. They
    // contribute no identity or authority and never leave this projection.
    delete target.expectedLifecycleRevision;
    delete target.expectedWriterRunId;
    return target;
  });
}
/** Synchronous: every delivered byte and anchor is owned before SDK loading or I/O. */
export function ownTurn(params: unknown): OwnedTurn {
  const advancementKey = id(own(params, "advancementKey"));
  const admission = anchor(own(params, "admission"), true) as OwnedTurn["admission"];
  const terminal = anchor(own(params, "terminal"));
  const sessionId = id(own(params, "sessionId")), sessionKey = id(own(params, "sessionKey"));
  for (const a of [admission, terminal]) if (a.sessionId !== sessionId || a.sessionKey !== sessionKey) refuse();
  for (const k of ["agentId", "generation"] as const) if (admission[k] !== terminal[k]) refuse();
  if (admission.rawSeq > terminal.rawSeq || admission.activeMessagePosition > terminal.activeMessagePosition) refuse();
  const messages = own(params, "messages");
  if (!Array.isArray(messages) || types.isProxy(messages) || messages.length < 1 || messages.length > 4096) refuse();
  const messagesJson = JSON.stringify(snapshotJson(messages));
  const digest = createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex");
  const targets = optionalTargets(params).map(t => snapshotJson(t, 32 * 1024) as Record<string, unknown>);
  return Object.freeze({ advancementKey, admission, terminal, sessionId, sessionKey, messagesJson, digest, targets });
}
export function descriptor(turn: OwnedTurn, store: string): AdmissionDescriptor {
  const convert = (a: NativeAnchor): AdmissionAnchor => ({ agentId: a.agentId, nativeStoreId: store,
    sessionKey: a.sessionKey, sessionId: a.sessionId, nativeGeneration: a.generation, entryId: a.entryId,
    sequence: String(a.rawSeq), effectiveParentId: a.effectiveParentId, messagePosition: String(a.activeMessagePosition), idempotencyKey: a.idempotencyKey ?? null });
  const result: AdmissionDescriptor = { advancementId: turn.advancementKey, owner: { engineId: PLUGIN_ID, pluginId: PLUGIN_ID },
    admission: { anchor: convert(turn.admission), logicalTurnId: turn.admission.logicalTurnId, role: "user" }, terminal: convert(turn.terminal),
    deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: turn.digest } };
  if (Buffer.byteLength(JSON.stringify(result)) > 32 * 1024) refuse();
  return result;
}
