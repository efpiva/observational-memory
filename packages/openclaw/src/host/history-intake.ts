import { id, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import { scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { CapturedTurn, RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { digest } from "@efpiva/observational-memory/stage-store-wire";
import { PLUGIN_ID } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, ownHistoryCapturedTurn, prepareInitialHistorySnapshot } from "./history-correspondence.ts";
import type { HistoryCorrespondenceCode, HistoryIntakeLimits, InitialHistorySnapshotResult } from "./history-correspondence.ts";
import { HISTORICAL_RETAINED_SOURCE_FORMAT } from "./historical-source-profile.ts";
import type { Placement } from "./storage-identity.ts";

const PUBLIC_MODULE = "openclaw/plugin-sdk/session-store-runtime";
export interface NativeHistoryRead {
  readonly agentId: string; readonly sessionKey: string; readonly sessionId: string; readonly storePath: string;
}
/** Trusted public SDK module, loaded only inside this background acquisition. */
export interface HistoryIntakeSdk { loadTranscriptEvents(request: NativeHistoryRead): Promise<unknown> }
export type HistoryIntakeModuleLoader = (specifier: typeof PUBLIC_MODULE) => Promise<HistoryIntakeSdk>;
export interface HistoryIntakeRequest {
  /** Host-verified configured logical locator, not a path derived from a session key. */
  readonly locator: NativeHistoryRead;
  /** Separately verified association of that configured locator to the physical store. */
  readonly physicalStore: Readonly<Placement>;
  readonly captureScope: Readonly<RuntimeScope>;
  readonly historicalScope: Readonly<RuntimeScope>;
  readonly capture: Readonly<CapturedTurn>;
  readonly windowId: string;
  readonly configurationRevision: string;
  readonly hostProfile: "openclaw-2026.11.5";
  readonly sourceFormat: typeof HISTORICAL_RETAINED_SOURCE_FORMAT;
  readonly importId: string;
  readonly limits: Readonly<HistoryIntakeLimits>;
}
export interface NativeHistoryContainerBinding extends Omit<HistoryIntakeRequest, "capture"> {
  readonly operation: "native_history_container_read";
  readonly boundary: Readonly<Omit<CapturedTurn, "messagesJson">>;
}
/** REQUIRED private, invocation-local background capability, not a boolean or captured-body
 * grant. The future SessionAccess/driver must implement this with actual container policy,
 * durable initial-boundary verification and supervised lifecycle ownership. Both checkCurrent
 * and guard must freshly verify exact session/configured locator/physical store, source owner,
 * window, saved boundary, config/profile and operation-specific authority against this binding.
 * guard must authorize this full container (including the suffix) before invoking read, then
 * recheck authority before release. It must not lend a foreground fence or model/tool authority.
 * This interface consumes a grant; it does not create one or attach any normal route.
 */
export interface NativeHistoryContainerCapability {
  assertLive(): void;
  checkCurrent(binding: NativeHistoryContainerBinding): Promise<void>;
  guard<T>(binding: NativeHistoryContainerBinding, read: () => Promise<T>): Promise<T>;
}
export type PreparedSnapshot = Extract<InitialHistorySnapshotResult, { status: "prepared" }>;
declare const acquisitionBrand: unique symbol;
/** Invocation-owned lazy source, minted only by this acquisition consumer. */
export type InitialHistorySnapshotAcquisition = (() => Promise<PreparedSnapshot>) & { readonly [acquisitionBrand]: true };
interface AcquiredHistorySnapshot {
  readonly kind: "original" | "reacquired";
  readonly snapshot: PreparedSnapshot;
}
const acquisitions = new WeakMap<InitialHistorySnapshotAcquisition, {
  readonly binding: NativeHistoryContainerBinding;
  readonly consume: () => Promise<AcquiredHistorySnapshot>;
}>();
/** Internal identity check, not an authorization grant. */
export function historyAcquisitionBinding(acquire: InitialHistorySnapshotAcquisition): NativeHistoryContainerBinding {
  const owned = acquisitions.get(acquire);
  if (!owned) return unavailable();
  return owned.binding;
}
/** Storage consumes the private acquisition closure, not caller-supplied provenance.
 * Only the guarded full-array reader can produce the reacquired branch. Supplying even
 * a genuinely prepared snapshot selects original reuse, never a fresh-read assertion. */
export function consumeInitialHistorySnapshotAcquisition(acquire: InitialHistorySnapshotAcquisition): Promise<AcquiredHistorySnapshot> {
  const owned = acquisitions.get(acquire);
  if (!owned) return unavailable();
  return owned.consume();
}

/** A service invocation may reuse its already-owned prepared snapshot. A restarted
 * invocation omits it and must reacquire under fresh container authority. Storage still
 * independently validates the exact prefix descriptor/chunks before any mutation, and
 * distinguishes original full-read diagnostics from a newly validated read's diagnostics.
 * Merely constructing this function performs no source read or policy check.
 */
export function createInitialHistorySnapshotAcquisition(request: HistoryIntakeRequest, capability: NativeHistoryContainerCapability,
  prepared?: PreparedSnapshot, loadModule: HistoryIntakeModuleLoader = specifier => import(specifier)): InitialHistorySnapshotAcquisition {
  const { binding, firstDeliveredMessage } = ownRequest(request);
  const consume: () => Promise<AcquiredHistorySnapshot> = prepared === undefined
    ? async () => Object.freeze({ kind: "reacquired", snapshot: await acquireOwnedSnapshot(binding, firstDeliveredMessage, capability, loadModule) })
    : async () => Object.freeze({ kind: "original", snapshot: prepared });
  const acquire = (async () => (await consume()).snapshot) as InitialHistorySnapshotAcquisition;
  acquisitions.set(acquire, Object.freeze({ binding, consume }));
  return Object.freeze(acquire);
}
class SnapshotPreparationFailure extends Error {
  declare readonly cause: Readonly<{ stage: "snapshot_preparation"; code: HistoryCorrespondenceCode }>;
  constructor(code: HistoryCorrespondenceCode, message = "OM_HISTORY_INTAKE_UNAVAILABLE") {
    super(message, { cause: Object.freeze({ stage: "snapshot_preparation", code }) });
  }
}
/** Preserve only our bounded content-free refusal. Never attach arbitrary host errors. */
export const historySnapshotPreparationFailure = (error: unknown, message = "OM_HISTORY_INTAKE_UNAVAILABLE"): Error | undefined =>
  error instanceof SnapshotPreparationFailure ? new SnapshotPreparationFailure(error.cause.code, message) : undefined;
export const historyIntakeUnavailable = (error?: unknown): never => {
  throw historySnapshotPreparationFailure(error) ?? new Error("OM_HISTORY_INTAKE_UNAVAILABLE");
};
const unavailable = historyIntakeUnavailable;
function path(value: unknown): string {
  const p = text(value, 4096);
  if (p.includes("\0")) return unavailable();
  return p; // Preserve the host-verified spelling; no resolution, environment or I/O.
}
function ownRequest(value: HistoryIntakeRequest) {
  const r = plainData(value, ["locator", "physicalStore", "captureScope", "historicalScope", "capture", "windowId",
    "configurationRevision", "hostProfile", "sourceFormat", "importId", "limits"]);
  const captureScope = Object.freeze(runtimeScope(r.captureScope)), historicalScope = Object.freeze(runtimeScope(r.historicalScope));
  for (const k of scopeKeys) if (k !== "nativeGeneration" && captureScope[k] !== historicalScope[k]) return unavailable();
  const { capture, messages } = ownHistoryCapturedTurn(r.capture as CapturedTurn, captureScope);
  if (capture.target.owner.engineId !== PLUGIN_ID || capture.target.owner.pluginId !== PLUGIN_ID) return unavailable();
  const l = plainData(r.locator, ["agentId", "sessionKey", "sessionId", "storePath"]);
  const locator = Object.freeze({ agentId: id(l.agentId), sessionKey: id(l.sessionKey), sessionId: id(l.sessionId), storePath: path(l.storePath) });
  for (const k of ["agentId", "sessionKey", "sessionId"] as const) if (locator[k] !== captureScope[k]) return unavailable();
  const p = plainData(r.physicalStore, ["stateRoot", "agentId", "nativeStoreId"]);
  const physicalStore = Object.freeze({ stateRoot: path(p.stateRoot), agentId: id(p.agentId), nativeStoreId: id(p.nativeStoreId) });
  if (physicalStore.agentId !== locator.agentId || physicalStore.nativeStoreId !== captureScope.nativeStoreId) return unavailable();
  if (r.hostProfile !== "openclaw-2026.11.5" || r.sourceFormat !== HISTORICAL_RETAINED_SOURCE_FORMAT) return unavailable();
  const rawLimits = plainData(r.limits, ["maxEvents", "maxEncodedBytes", "maxEventBytes"]);
  for (const k of Object.keys(HISTORY_INTAKE_LIMITS) as (keyof HistoryIntakeLimits)[]) {
    const n = rawLimits[k];
    if (typeof n !== "number" || !Number.isSafeInteger(n) || n < 1 || n > HISTORY_INTAKE_LIMITS[k]) return unavailable();
  }
  const limits = Object.freeze({ ...rawLimits }) as unknown as Readonly<HistoryIntakeLimits>;
  const binding: NativeHistoryContainerBinding = Object.freeze({ operation: "native_history_container_read", locator, physicalStore,
    captureScope, historicalScope, boundary: Object.freeze({ recordedRevision: capture.recordedRevision, target: capture.target, captureFormat: capture.captureFormat }),
    windowId: id(r.windowId), configurationRevision: digest(r.configurationRevision), hostProfile: r.hostProfile,
    sourceFormat: r.sourceFormat, importId: id(r.importId), limits });
  return { binding, firstDeliveredMessage: messages[0] };
}

/** Internal acquisition consumer only. Inert until a private owner supplies real durable
 * boundary/container authority (Tasks 3/4/6). No grant defaults, persistence or registration.
 * The public full-array read has no cursor, generation token, maxBytes or cancellation.
 * Its suffix is never returned. Post-read bounds are not native resource qualification.
 * The returned promise holds through actual issued-read settlement even if guard revokes
 * early; the owner must supervise this promise, not race it against local abort.
 */
export async function acquireInitialHistorySnapshot(request: HistoryIntakeRequest, capability: NativeHistoryContainerCapability,
  loadModule: HistoryIntakeModuleLoader = specifier => import(specifier)): Promise<PreparedSnapshot> {
  try {
    const { binding, firstDeliveredMessage } = ownRequest(request);
    return await acquireOwnedSnapshot(binding, firstDeliveredMessage, capability, loadModule);
  } catch (error) { return unavailable(error); }
}

async function acquireOwnedSnapshot(binding: NativeHistoryContainerBinding, firstDeliveredMessage: unknown,
  capability: NativeHistoryContainerCapability, loadModule: HistoryIntakeModuleLoader): Promise<PreparedSnapshot> {
  try {
    if (!capability || typeof capability.assertLive !== "function" || typeof capability.checkCurrent !== "function"
      || typeof capability.guard !== "function" || typeof loadModule !== "function") return unavailable();
    // Retain the capability's receiver and methods, not mutable caller selections.
    const live = capability.assertLive.bind(capability), check = capability.checkCurrent.bind(capability), guard = capability.guard.bind(capability);
    live(); await check(binding); live();
    const sdk = await loadModule(PUBLIC_MODULE); live();
    const method = sdk?.loadTranscriptEvents;
    if (typeof method !== "function") return unavailable();
    const read = method.bind(sdk);
    const issued: { open: boolean; attempts: number; pending?: Promise<PreparedSnapshot> } = { open: true, attempts: 0 };
    let failed = false, failure: unknown;
    try {
      await guard(binding, () => {
        if (!issued.open || ++issued.attempts !== 1) return unavailable();
        live(); // Last synchronous check immediately before the single host call.
        issued.pending = (async () => {
          const raw = await read(binding.locator);
          // Capture at delivery, before guard/checkCurrent can cross another await.
          const snapshot = prepareInitialHistorySnapshot({ events: raw as readonly unknown[], captureScope: binding.captureScope,
            historicalScope: binding.historicalScope, target: binding.boundary.target, firstDeliveredMessage,
            importId: binding.importId, limits: binding.limits });
          if (snapshot.status !== "prepared") throw new SnapshotPreparationFailure(snapshot.code);
          return snapshot;
        })();
        return issued.pending;
      });
    } catch (error) { failed = true; failure = error; }
    finally { issued.open = false; }
    // Even an early guard rejection must not release supervision while the host read
    // is still in flight. No abort race, retry, second read or raw-result exposure.
    let snapshot: PreparedSnapshot | undefined;
    try { if (issued.pending) snapshot = await issued.pending; } catch (error) { failed = true; failure = error; }
    if (failed || issued.attempts !== 1 || !snapshot) return unavailable(failure);
    live(); await check(binding); live();
    return snapshot;
  } catch (error) { return unavailable(error); } // Never echo host errors, paths, source bytes or policy details.
}
